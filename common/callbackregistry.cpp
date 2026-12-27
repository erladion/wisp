#include "callbackregistry.h"

#include <utility>

namespace Wisp {

void CallbackRegistry::add(const std::string& topic, Callback callback, void* instance, Origin scope) {
  std::shared_ptr<const EntryList>& current = m_callbacks[topic];
  auto next = current ? std::make_shared<EntryList>(*current) : std::make_shared<EntryList>();
  next->push_back({instance, std::move(callback), scope});
  current = std::move(next);

  if (scope != Origin::Any) {
    m_scopedCount++;
  }
}

CallbackRegistry::Removal CallbackRegistry::remove(const std::string& topic, void* instance) {
  auto it = m_callbacks.find(topic);
  if (it == m_callbacks.end()) {
    return Removal::Nothing;
  }

  auto next = std::make_shared<EntryList>();
  next->reserve(it->second->size());
  for (const Entry& entry : *it->second) {
    if (entry.instance != instance) {
      next->push_back(entry);
    } else if (entry.scope != Origin::Any) {
      m_scopedCount--;
    }
  }

  if (next->empty()) {
    m_callbacks.erase(it);
    return Removal::TopicDropped;
  }
  const bool isScopeChanged = unionScope(*next) != unionScope(*it->second);
  it->second = std::move(next);
  return isScopeChanged ? Removal::ScopeChanged : Removal::Nothing;
}

Origin CallbackRegistry::scopeOf(const std::string& topic) const {
  const std::shared_ptr<const EntryList> pEntries = find(topic);
  return pEntries ? unionScope(*pEntries) : Origin::Any;
}

CallbackRegistry::Matches CallbackRegistry::match(const std::string& topic) const {
  Matches matches;
  matches.m_pExact = find(topic);
  if (topic != Keys::WILDCARD_TOPIC) {
    matches.m_pWildcard = find(Keys::WILDCARD_TOPIC);
  }
  return matches;
}

Origin CallbackRegistry::unionScope(const EntryList& entries) {
  Origin scope = static_cast<Origin>(0);
  for (const Entry& entry : entries) {
    scope = widen(scope, entry.scope);
  }
  return scope;
}

std::shared_ptr<const CallbackRegistry::EntryList> CallbackRegistry::find(const std::string& topic) const {
  auto it = m_callbacks.find(topic);
  return it != m_callbacks.end() ? it->second : nullptr;
}

}  // namespace Wisp
