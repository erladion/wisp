#ifndef DEDUPHISTORY_H
#define DEDUPHISTORY_H

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <utility>
#include <vector>

namespace Wisp {

/* The ids of recently routed messages, which is what keeps one from going round
   a mesh forever.

   Two rotating windows: ids land in the current one, and once that holds
   windowSize the older is forgotten wholesale. So between one and two windows'
   worth are remembered, with no allocation or eviction per message. */
class DedupHistory {
public:
  explicit DedupHistory(std::size_t windowSize = 10000)
      : m_windowSize(windowSize), m_current(capacityFor(windowSize)), m_previous(capacityFor(windowSize)) {}

  // Remembers a message uuid. False if it already was.
  bool remember(const std::string& uuid) {
    const MessageId id = idFrom(uuid);
    if (m_current.contains(id) || m_previous.contains(id)) {
      return false;
    }
    m_current.insert(id);
    if (m_current.size() >= m_windowSize) {
      std::swap(m_current, m_previous);
      m_current.clear();
    }
    return true;
  }

private:
  struct MessageId {
    std::uint64_t hi;
    std::uint64_t lo;

    bool operator==(const MessageId& other) const { return hi == other.hi && lo == other.lo; }
    bool isEmptySlot() const { return hi == 0 && lo == 0; }
  };

  // Insert-only open-addressed set: no per-insert allocation (unordered_set
  // pays a node per element). Never grown; the capacity is a power of two.
  class IdSet {
  public:
    explicit IdSet(std::size_t capacity) : m_slots(capacity), m_count(0) {}

    bool contains(const MessageId& id) const { return !m_slots[slotFor(id)].isEmptySlot(); }

    // `id` must not be in the set yet.
    void insert(const MessageId& id) {
      m_slots[slotFor(id)] = id;
      m_count++;
    }

    std::size_t size() const { return m_count; }

    void clear() {
      std::fill(m_slots.begin(), m_slots.end(), MessageId{0, 0});
      m_count = 0;
    }

  private:
    // Where `id` is, or the empty slot where it would go.
    std::size_t slotFor(const MessageId& id) const {
      const std::size_t mask = m_slots.size() - 1;
      std::size_t index = (id.hi ^ (id.lo * 0x9e3779b97f4a7c15ULL)) & mask;
      while (!m_slots[index].isEmptySlot() && !(m_slots[index] == id)) {
        index = (index + 1) & mask;
      }
      return index;
    }

    std::vector<MessageId> m_slots;
    std::size_t m_count;
  };

  // Keeps the load factor below 1/3.
  static std::size_t capacityFor(std::size_t windowSize) {
    std::size_t capacity = 1;
    while (capacity <= windowSize * 3) {
      capacity *= 2;
    }
    return capacity;
  }

  // Binary uuids are used as they are; any other shape (e.g. a 36-char text uuid
  // from an older peer) is hashed down with two independent FNV-1a streams.
  static MessageId idFrom(const std::string& uuid) {
    MessageId id{14695981039346656037ULL, 0x2545f4914f6cdd1dULL};
    if (uuid.size() == 16) {
      std::memcpy(&id.hi, uuid.data(), 8);
      std::memcpy(&id.lo, uuid.data() + 8, 8);
    } else {
      for (const unsigned char c : uuid) {
        id.hi = (id.hi ^ c) * 1099511628211ULL;
        id.lo = (id.lo ^ c) * 0x9e3779b97f4a7c15ULL;
      }
    }
    if (id.isEmptySlot()) {
      id.lo = 1;  // an id that reads as an empty slot could never be found
    }
    return id;
  }

private:
  std::size_t m_windowSize;
  IdSet m_current;
  IdSet m_previous;
};

}  // namespace Wisp

#endif  // DEDUPHISTORY_H
