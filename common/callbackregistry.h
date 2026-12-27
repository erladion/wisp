#ifndef CALLBACKREGISTRY_H
#define CALLBACKREGISTRY_H

#include <cstddef>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "messagekeys.h"

namespace Wisp {

/* Which callbacks are registered on which topics, and which of them a message
   triggers.

   Not thread-safe: ConnectionManager guards it with a mutex of its own, which it
   also holds while telling the broker about a change. */
class CallbackRegistry {
public:
  using Callback = std::function<void(const std::string&)>;

private:
  struct Entry {
    void* instance;
    Callback func;
    Origin scope;
  };

  // Immutable once stored: a change replaces the whole list, so a dispatch can
  // walk the one it holds without the lock.
  using EntryList = std::vector<Entry>;

public:
  // The callbacks for one message, unaffected by later changes to the registry.
  class Matches {
  public:
    bool empty() const { return !m_pExact && !m_pWildcard; }

    // Those that accept this origin, the topic's own before the wildcard's.
    template <typename Visitor>
    void forEach(bool isLocal, Visitor visit) const {
      for (const EntryList* pList : {m_pExact.get(), m_pWildcard.get()}) {
        if (!pList) {
          continue;
        }
        for (const Entry& entry : *pList) {
          if (scopeAccepts(entry.scope, isLocal)) {
            visit(entry.func);
          }
        }
      }
    }

  private:
    friend class CallbackRegistry;

    std::shared_ptr<const EntryList> m_pExact;
    std::shared_ptr<const EntryList> m_pWildcard;
  };

  // What the broker has to be told after remove().
  enum class Removal {
    Nothing,
    ScopeChanged,  // the remaining callbacks want fewer origins
    TopicDropped,  // that was the last callback on the topic
  };

  void add(const std::string& topic, Callback callback, void* instance, Origin scope);

  // Drops every callback `instance` registered on `topic`.
  Removal remove(const std::string& topic, void* instance);

  // The origins a topic's callbacks want between them. The broker knows one
  // scope per subscription, so it is asked for this; Matches does the rest.
  Origin scopeOf(const std::string& topic) const;

  // Callbacks on the wildcard topic match every message.
  Matches match(const std::string& topic) const;

  // Whether any callback wants less than Origin::Any. With none there is no
  // need to work out where a message came from.
  bool hasScoped() const { return m_scopedCount > 0; }

  template <typename Visitor>
  void forEachTopic(Visitor visit) const {
    for (const auto& entry : m_callbacks) {
      visit(entry.first);
    }
  }

private:
  static Origin unionScope(const EntryList& entries);
  std::shared_ptr<const EntryList> find(const std::string& topic) const;

private:
  std::map<std::string, std::shared_ptr<const EntryList>> m_callbacks;
  std::size_t m_scopedCount = 0;
};

}  // namespace Wisp

#endif  // CALLBACKREGISTRY_H
