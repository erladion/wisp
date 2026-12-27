#ifndef CONNECTIONMANAGER_H
#define CONNECTIONMANAGER_H

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "anyframe.h"
#include "config.h"
#include "logger.h"
#include "messagekeys.h"
#include "safequeue.h"

namespace Wisp {

/* Forward declared rather than included: Envelope carries a
   broker::MessageHeader and WorkerInterface is spelled in terms of it, so
   including either would put <broker.pb.h> - and through it most of protobuf -
   in front of every translation unit that touches this header, whether or not
   it ever sends a protobuf message. Both are complete in connectionmanager.cpp,
   which is the only place this class touches an envelope; the templated API
   below deals in encoded bytes.

   Keep it that way. <wireframe.h> and <workerinterface.h> are still there for
   code that needs the framing itself - the broker, the worker, the CLI. */
struct Envelope;
class WorkerInterface;

using MessageCallback = std::function<void(const std::string&)>;

struct CallbackEntry {
  void* instance;
  MessageCallback func;
  // Which origins this registration wants; see Origin in messagekeys.h.
  Origin scope;
};

// Registrations per topic are stored as immutable snapshots: dispatch grabs
// the shared_ptr under the lock and iterates outside it, allocation-free;
// (un)registration replaces the whole list (copy-on-write - rare and cheap).
using CallbackList = std::vector<CallbackEntry>;

template <typename T, typename Enable = void>
struct DataSerializer {
  static constexpr bool is_specialized = false;

  // std::string serialize(const T& value);
  // T deserialize(const std::string& bytes);
};

// Dependent-false for static_assert in discarded if-constexpr branches.
template <typename T>
inline constexpr bool always_false_v = false;

template <typename T>
struct CallableTraits : CallableTraits<decltype(&T::operator())> {};

template <typename ClassType, typename ReturnType, typename Arg>
struct CallableTraits<ReturnType (ClassType::*)(Arg) const> {
  using ArgType = Arg;
};

template <typename ClassType, typename ReturnType, typename Arg>
struct CallableTraits<ReturnType (ClassType::*)(Arg)> {
  using ArgType = Arg;
};

template <typename ReturnType, typename Arg>
struct CallableTraits<ReturnType (*)(Arg)> {
  using ArgType = Arg;
};

/* No ArgType, deliberately: a no-argument callable must fail substitution in
   registerCallback's BaseT default so it falls through to the void() overload.

   Every no-argument spelling needs its own specialization. Anything not listed
   here lands in the primary template above, which then asks a member-pointer
   (or function-pointer) type for its operator() - a hard error raised deep in
   template instantiation rather than a clean SFINAE fallthrough. A `mutable`
   lambda's operator() is non-const, so the const form alone is not enough. */
template <typename ClassType, typename ReturnType>
struct CallableTraits<ReturnType (ClassType::*)() const> {};

template <typename ClassType, typename ReturnType>
struct CallableTraits<ReturnType (ClassType::*)()> {};

template <typename ReturnType>
struct CallableTraits<ReturnType (*)()> {};

/* Implementation of the encoding the templated API above needs.

   Not part of the public surface, the way Detail::peerLinkId is not part of the
   broker's. It lives in a shipped header only because the API is templated:
   encodePayload and decodePayload are instantiated in the caller's translation
   unit, so their definitions have to be visible here. Being reachable is a
   consequence of that, not an invitation - these may change with any release.

   What is genuinely supported for reading a payload is elsewhere:
   ConnectionManager::tryUnpack when the type is known, and Wisp::AnyFrame in
   <anyframe.h> when it is not. */
namespace Detail {

// Kept as the name the encoding paths below read; AnyFrame owns the value.
inline constexpr std::string_view ANY_TYPE_URL_PREFIX = AnyFrame::TYPE_URL_PREFIX;

// Appends one length-delimited protobuf field (tag byte + varint length +
// bytes) - the only encoding a google.protobuf.Any frame needs.
inline void appendLengthDelimited(std::string& out, char tag, std::string_view bytes) {
  out += tag;
  std::uint64_t n = bytes.size();
  while (n >= 0x80) {
    out += static_cast<char>((n & 0x7f) | 0x80);
    n >>= 7;
  }
  out += static_cast<char>(n);
  out.append(bytes.data(), bytes.size());
}

// The decoding half is public API; this is the spelling the templates below
// were written against.
/* True for a type that speaks protobuf's message API.

   Detected by the members encodePayload and tryUnpack below actually call,
   rather than by deriving from google::protobuf::Message - which is the whole
   of why this header used to include <google/protobuf/message.h>. Slightly more
   permissive than the base-class test it replaces: a type carrying all four of
   these members and no relation to protobuf would now be encoded as one, rather
   than reaching the static_assert. Nothing outside protobuf carries that set. */
template <typename T, typename = void>
struct IsProtobufMessage : std::false_type {};

template <typename T>
struct IsProtobufMessage<T, std::void_t<decltype(std::declval<const T&>().SerializeAsString()), decltype(std::declval<const T&>().GetTypeName()),
                                        decltype(std::declval<T&>().ParseFromArray(nullptr, 0)), decltype(std::declval<T&>().Clear())>>
    : std::true_type {};

inline bool readAnyFrame(std::string_view raw, std::string_view& typeUrl, std::string_view& valueBytes) {
  return AnyFrame::read(raw, typeUrl, valueBytes);
}

template <typename T>
bool tryUnpack(const std::string& raw, T& outMsg) {
  // Payloads packed by sendMessage()/replyToSender() arrive as a serialized
  // Any. If the bytes are Any-shaped, commit to that interpretation: a type
  // mismatch is a hard failure, not a reason to re-parse the envelope bytes
  // as T (proto3 parsing is permissive enough that this would often
  // "succeed" and hand the callback a garbage-filled message). The frame is
  // read in place, so the payload bytes are parsed exactly once.
  std::string_view typeUrl;
  std::string_view valueBytes;
  if (readAnyFrame(raw, typeUrl, valueBytes) && typeUrl.substr(0, ANY_TYPE_URL_PREFIX.size()) == ANY_TYPE_URL_PREFIX) {
    if (typeUrl.substr(ANY_TYPE_URL_PREFIX.size()) != outMsg.GetTypeName()) {
      return false;
    }
    return outMsg.ParseFromArray(valueBytes.data(), static_cast<int>(valueBytes.size()));
  }

  // Not an Any: treat as a bare serialized T (e.g. a raw payload frame).
  outMsg.Clear();
  return outMsg.ParseFromString(raw);
}

// The single source of truth for how a C++ value maps onto a payload frame and
// back; sendMessage/replyToSender/registerCallback all funnel through here.
// Returns the opaque bytes that become the Envelope's payload frame. Dispatch
// order: DataSerializer specializations, then protobuf, then std::string, then
// trivially copyable structs.
template <typename T>
std::string encodePayload(const T& value) {
  if constexpr (DataSerializer<T>::is_specialized) {
    return DataSerializer<T>::serialize(value);
  } else if constexpr (IsProtobufMessage<T>::value) {
    // Packed into an Any so the bytes stay self-describing: the broker forwards
    // them opaquely, and the receiver's tryUnpack() can recover the type. The
    // frame is assembled by hand - PackFrom + SerializeAsString would serialize
    // the payload and then copy it wholesale into the wrapper. Wire-identical
    // to a real Any.
    const std::string body = value.SerializeAsString();
    std::string out;
    out.reserve(ANY_TYPE_URL_PREFIX.size() + value.GetTypeName().size() + body.size() + 16);
    appendLengthDelimited(out, '\x0a', std::string(ANY_TYPE_URL_PREFIX) + std::string(value.GetTypeName()));  // Any.type_url
    appendLengthDelimited(out, '\x12', body);                                                              // Any.value
    return out;
  } else if constexpr (std::is_same<T, std::string>::value) {
    return value;
  } else if constexpr (std::is_trivially_copyable<T>::value && std::is_standard_layout<T>::value) {
    // Byte-copied structs assume both endpoints share the same ABI; layout
    // and padding are not part of the wire contract.
    return std::string(reinterpret_cast<const char*>(&value), sizeof(T));
  } else {
    static_assert(always_false_v<T>,
                  "No wire encoding for this type. Expected a protobuf Message, a DataSerializer-specialized type, "
                  "std::string, or a trivially copyable standard-layout struct.");
  }
}

// `raw` is the payload frame handleMessage hands to callbacks: a serialized Any
// for protobuf payloads, the raw bytes otherwise. T must be
// default-constructible.
template <typename T>
bool decodePayload(const std::string& raw, T& out) {
  if constexpr (DataSerializer<T>::is_specialized) {
    try {
      out = DataSerializer<T>::deserialize(raw);
      return true;
    } catch (const std::exception&) {
      return false;
    }
  } else if constexpr (IsProtobufMessage<T>::value) {
    return tryUnpack(raw, out);
  } else if constexpr (std::is_same<T, std::string>::value) {
    out = raw;
    return true;
  } else if constexpr (std::is_trivially_copyable<T>::value && std::is_standard_layout<T>::value) {
    if (raw.size() != sizeof(T)) {
      return false;
    }
    std::memcpy(&out, raw.data(), sizeof(T));
    return true;
  } else {
    static_assert(always_false_v<T>,
                  "No wire decoding for this type. Expected a protobuf Message, a DataSerializer-specialized type, "
                  "std::string, or a trivially copyable standard-layout struct.");
  }
}

}  // namespace Detail

// How a request ended; see ConnectionManager::tryRequest.
enum class RequestResult {
  Replied,
  NotInitialized,
  InsideCallback,  // refused: it would block the thread that delivers the reply
  InvalidTopic,
  QueueFull,
  TimedOut,
};

class ConnectionManager {
public:
  static void init(const ConnectionConfig& config);

  /* Tears down the singleton: the processing thread and the worker are stopped
     and joined before this returns. A getInstance() snapshot held elsewhere
     keeps the object alive past this call, but it is inert by then.

     Not callable from inside a message callback - that would join the
     processing thread from itself; it logs and does nothing. Shut down from
     the thread that owns the connection. */
  static void shutdown();

  // True while the broker connection is up. init() returns before the
  // connection finishes coming online.
  static bool isConnected();

  // init() has been called and shutdown() has not.
  static bool isInitialized();

  // Blocks until the broker connection is up, for at most timeoutMs.
  // Returns true once connected. A timeout is not terminal: the worker
  // keeps retrying in the background.
  static bool waitForConnection(int timeoutMs);

  /* Block until the broker has processed everything sent from this client so
     far, or timeoutMs elapses.

     Sending is asynchronous - the calls below queue, and a worker thread puts
     the bytes on the wire - so on their own they say nothing about what the
     broker has actually seen. This waits for the broker to answer a heartbeat
     sent behind that traffic, which (deliveries being ordered) is evidence it
     has already routed all of it. Use it where that matters: confirming a
     publish before exiting, or knowing a subscription is live before provoking
     the traffic it is meant to catch.

     False on timeout or while offline; neither loses anything queued. Safe from
     a message callback - it waits on the worker thread, not the one dispatching
     callbacks. */
  static bool flush(int timeoutMs);

  /* Queue a message for the broker. False if it was not queued: init() has not
     been called, the queue is full, or `key` is in the reserved __KEY__
     namespace, which a broker drops. */
  static bool sendMessage(const std::string& key, const std::string& message);
  static bool sendData(const std::string& key, const std::string_view& data);
  static bool sendDataRaw(const std::string& key, const char* data, int len);

  /* Publish on `key`, naming `replyTopic` for a responder to answer on - the
     non-blocking half of request/reply.

     Subscribe to `replyTopic` first, send, and handle the answer in that
     callback. sendRequest() below does the same and then blocks until the
     answer arrives, which a message handler cannot do (it would stall the very
     thread that dispatches the reply) and a frame loop or UI thread should not.
     The responder side is identical either way: replyToSender() reads this
     field, so a responder cannot tell the two apart.

     Nothing here expires. A reply that never comes is indistinguishable from
     one still on its way, so the caller decides how long to care and
     unregisters the reply topic when it is done - a loop that is already
     ticking is better placed to make that judgement than the library.

     `replyTopic` must not be in the reserved __KEY__ namespace, which a broker
     drops rather than routes; such a reply would be lost in silence, so it is
     refused here instead. Use makeReplyTopic() to get one that is unique and
     within the broker's topic-length limit. */
  static bool sendMessage(const std::string& key, const std::string& message, const std::string& replyTopic);

  /* A reply topic no concurrent request will collide with, derived from the
     request topic so a tap still shows the two together.

     Kept inside MAX_TOPIC_LENGTH_BYTES by trimming the request topic if it has
     to be: an over-long __SUBSCRIBE__ is rejected by the broker silently, which
     would leave a caller waiting for a reply that was never routable. */
  static std::string makeReplyTopic(const std::string& requestTopic);

  // Move the broker to a different discovery cluster at runtime (sends a
  // __SET_CLUSTER__ message). `name` must be 1-64 bytes without '|'; an invalid
  // name is refused here rather than dropped silently by the broker. False if
  // the name is invalid or there is no active connection. Any connected client
  // may do this - it is handled by the receiving broker only, never forwarded.
  static bool setCluster(const std::string& name);

  // Pointers and arrays are excluded so string literals and char* still pick
  // the plain std::string overload above. Encoding rules live in
  // Detail::encodePayload.
  template <typename T, typename std::enable_if<!std::is_pointer<T>::value && !std::is_array<T>::value, int>::type = 0>
  static bool sendMessage(const std::string& key, const T& value) {
    // Encoded here (a template must be), then handed to the byte-level path -
    // which addresses the envelope exactly as this used to. Keeping the
    // envelope out of the header is what lets protobuf stay out of it too.
    return sendData(key, Detail::encodePayload(value));
  }

  // The same, naming a reply topic; see the three-argument sendMessage above
  // for what that means and what it does not do.
  template <typename T, typename std::enable_if<!std::is_pointer<T>::value && !std::is_array<T>::value, int>::type = 0>
  static bool sendMessage(const std::string& key, const T& value, const std::string& replyTopic) {
    // Encoded here (the templates must be), then handed to the shared path so
    // the reply-topic rules are enforced in exactly one place.
    return sendEncodedWithReply(key, Detail::encodePayload(value), replyTopic);
  }

  /* Dispatches on the callback's argument type. The BaseT default argument
     doubles as SFINAE: callables without a single-argument signature (e.g.
     void() lambdas) fail substitution and fall through to the overloads below.
     Decoding rules live in Detail::decodePayload.

     `scope` narrows what triggers the callback to messages published on this
     client's own broker (Origin::Local) or to what the mesh carried in
     (Origin::Mesh); the default fires on both, as it always has. Registrations
     on the same topic may differ - what the broker is asked to send is their
     union, and each callback is filtered on delivery - so a local-only handler
     stays local-only even beside a wildcard subscription that wants
     everything.

     Against a broker predating scopes, both the union sent and the filter fall
     back to Origin::Any: an unrecognized subscription is widened, never
     dropped.

     False, registering nothing, if `key` is empty or longer than
     MAX_TOPIC_LENGTH_BYTES: a broker ignores such a subscription. */
  template <typename Callable, typename BaseT = typename std::decay<typename CallableTraits<Callable>::ArgType>::type>
  static bool registerCallback(const std::string& key, Callable func, void* instance = nullptr, Origin scope = Origin::Any) {
    // mutable so a `mutable` user callable (whose operator() is non-const) can
    // be invoked through the copy captured here.
    return registerInternal(
        key,
        [func, key](const std::string& raw) mutable {
          BaseT value;
          if (Detail::decodePayload(raw, value)) {
            func(value);
          } else {
            Logger::Log(Logger::Error, "Failed to decode message for key: " + key);
          }
        },
        instance, scope);
  }

  template <typename ClassType, typename ArgType>
  static bool registerCallback(const std::string& key, void (ClassType::*method)(ArgType), ClassType* instance, Origin scope = Origin::Any) {
    return registerCallback(
        key, [instance, method](ArgType arg) { (instance->*method)(std::forward<ArgType>(arg)); }, instance, scope);
  }

  template <typename ClassType>
  static bool registerCallback(const std::string& key, void (ClassType::*method)(), ClassType* instance, Origin scope = Origin::Any) {
    return registerCallback(
        key, [instance, method]() { (instance->*method)(); }, instance, scope);
  }

  // Callables that take no argument, including plain function pointers - a
  // std::function<void()> accepts those too, so a separate void(*)() overload
  // would only make a captureless `[]{}` ambiguous between the two.
  static bool registerCallback(const std::string& key, std::function<void()> callback, void* instance = nullptr, Origin scope = Origin::Any) {
    return registerInternal(
        key,
        [callback](const std::string& /* ignored */) {
          if (callback) {
            callback();
          }
        },
        instance, scope);
  }

  static bool registerCallback(const std::string& key, MessageCallback cb, Origin scope = Origin::Any);

  template <typename T>
  static bool tryUnpack(const std::string& raw, T& outMsg) {
    return Detail::tryUnpack(raw, outMsg);
  }

  static void unregisterCallback(const std::string& key, void* instance);

  static bool sendRequest(const std::string& requestTopic, const std::string& payload, std::string& outResponse, int timeoutMs = 5000);

  // The same, saying why there is no reply.
  static RequestResult tryRequest(const std::string& requestTopic, const std::string& payload, std::string& outResponse, int timeoutMs = 5000);

  /* The same, encoding the request and decoding the reply by the rules in
     Detail::encodePayload / decodePayload - so a request travels exactly as the
     same value would through sendMessage<T>, and a DataSerializer-specialized
     type works here as it does everywhere else.

     Pointers and arrays are excluded for the same reason as sendMessage above:
     without it a string literal would bind here (ReqT = char[N], which is
     trivially copyable) and be sent as raw bytes including its NUL, rather than
     picking the plain std::string overload. */
  template <typename ReqT, typename ResT, typename std::enable_if<!std::is_pointer<ReqT>::value && !std::is_array<ReqT>::value, int>::type = 0>
  static bool sendRequest(const std::string& requestTopic, const ReqT& payload, ResT& outResponse, int timeoutMs = 5000) {
    std::string rawResponse;
    if (!sendRequest(requestTopic, Detail::encodePayload(payload), rawResponse, timeoutMs)) {
      return false;
    }
    return Detail::decodePayload(rawResponse, outResponse);
  }

  static bool replyToSender(const std::string& data);

  // Whether the calling thread is in a callback for a message that asked for a
  // reply, which is when replyToSender() has somewhere to send one.
  static bool isHandlingRequest();

  // Same encoding rules as sendMessage above; the reply addressing is stamped
  // on by sendReplyEnvelope, which owns the thread-local request context.
  template <typename T, typename std::enable_if<!std::is_pointer<T>::value && !std::is_array<T>::value, int>::type = 0>
  static bool replyToSender(const T& value) {
    // Same split as the three-argument sendMessage: encode in the header,
    // address the reply in one place in the implementation.
    return replyToSenderEncoded(Detail::encodePayload(value));
  }

private:
  ConnectionManager(const ConnectionConfig& config);
  ~ConnectionManager();

  // Stop and join the processing thread and the worker. Idempotent; must not
  // run on the processing thread (see shutdown()).
  void teardown();

  void resubscribeAll();
  static bool registerInternal(const std::string& key, MessageCallback callback, void* instance, Origin scope);

  // Snapshot of s_instance taken under s_initMutex. Callers keep the returned
  // shared_ptr alive for the duration of their work, so a concurrent
  // shutdown() can't destroy the instance out from under them.
  static std::shared_ptr<ConnectionManager> getInstance();

  bool sendDataInternal(const std::string& key, const std::string_view& data);

  /* Send an already-encoded payload with a reply topic, validating the topic
     first. Shared by the plain and templated three-argument sendMessage: the
     templated one has to encode in the header, but the rules belong in one
     place. Sink: call with std::move to avoid copying the payload. */
  static bool sendEncodedWithReply(const std::string& key, std::string payload, const std::string& replyTopic);

  /* Send an already-encoded payload back to the sender of the message being
     handled. Shared by the plain and templated replyToSender for the same
     reason as sendEncodedWithReply above: the templated one has to encode in
     the header, and the reply addressing belongs in one place. Sink: call with
     std::move to avoid copying the payload. */
  static bool replyToSenderEncoded(std::string payload);
  // Sink: call with std::move to send without copying the payload.
  bool sendRawEnvelope(Envelope envelope);

  // Stamps the current request's reply addressing onto `reply` and sends it;
  // the payload must already be encoded. Sink: call with std::move.
  bool sendReplyEnvelope(Envelope reply);

  void processingLoop();
  void handleMessage(const Envelope& env);

  void performRegistration(const std::string& key, MessageCallback callback, void* instance, Origin scope);
  void performUnregistration(const std::string& key, void* instance);
  Envelope createControlEnvelope(const std::string& controlKey, const std::string& topic);
  // A __SUBSCRIBE__ for `key` asking for the union of what its registrations
  // want. m_mapMutex must be held.
  Envelope createSubscribeEnvelope(const std::string& key) const;

private:
  static std::shared_ptr<ConnectionManager> s_instance;
  static std::mutex s_initMutex;

  std::string m_clientId;

  std::unique_ptr<WorkerInterface> m_pWorker;

  // Held by pointer because Envelope is incomplete here; created in the
  // constructor, where it is not.
  std::unique_ptr<SafeQueue<Envelope>> m_queue;
  std::thread m_processingThread;
  std::atomic<bool> m_running;
  std::atomic<bool> m_connected;

  // Signaled on every status change and on shutdown; waitForConnection
  // waits on it. Innermost lock: never held while taking another mutex.
  std::mutex m_statusMutex;
  std::condition_variable m_statusCv;

  std::mutex m_mapMutex;
  std::map<std::string, std::shared_ptr<const CallbackList>> m_msgHandlers;
  /* Registrations that asked for something narrower than Origin::Any, guarded
     by m_mapMutex like the map itself.

     Classifying a message means asking the worker which broker it is connected
     to; with none of these there is nothing to classify, so a client that never
     scopes a callback pays nothing per message for the feature existing. */
  std::size_t m_scopedHandlers;

  static std::vector<std::tuple<std::string, MessageCallback, void*, Origin>> s_pendingMsgCallbacks;
};

}  // namespace Wisp

#endif  // CONNECTIONMANAGER_H
