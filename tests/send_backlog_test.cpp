#include <gtest/gtest.h>

#include <chrono>
#include <functional>
#include <string>
#include <vector>

#include "messagekeys.h"
#include "safequeue.h"
#include "sendbacklog.h"
#include "wireframe.h"

using namespace Wisp;

using namespace std::chrono_literals;

/* The send order on its own. The pipe here fills on command, and can queue more
   while a message is being sent - the moments control_ordering_test.cpp can only
   hope to hit with a real socket. */

namespace {

class FakePipe : public SendPipe {
public:
  bool send(const Envelope& message) override { return take(message.header.topic()); }
  bool send(const Wire::WireMessage& message) override { return take(message.payload); }
  void noteDropped() override { m_dropped++; }

  // Messages it takes before it is full.
  int m_room = 1000000;
  int m_dropped = 0;
  std::vector<std::string> m_sent;
  // Called with each message as it is sent.
  std::function<void(const std::string&)> m_onSend;

private:
  bool take(const std::string& name) {
    if (m_room == 0) {
      return false;
    }
    m_room--;
    m_sent.push_back(name);
    if (m_onSend) {
      m_onSend(name);
    }
    return true;
  }
};

}  // namespace

class SendBacklogTest : public ::testing::Test {
protected:
  using Names = std::vector<std::string>;

  void queueControl(const std::string& name) { m_control.push(Wire::makeControl(Keys::SUBSCRIBE, "client", name), 0ms); }

  void queueData(const std::string& name) {
    Envelope message;
    message.header.set_topic(name);
    m_data.push(std::move(message), 0ms);
  }

  void queueEncoded(const std::string& name) { m_encoded.push(Wire::makeWireMessage(std::string(), name), 0ms); }

  SafeQueue<Envelope> m_control{SendBacklog::ControlLimit};
  SafeQueue<Envelope> m_data;
  SafeQueue<Wire::WireMessagePtr> m_encoded;
  SendBacklog m_backlog{m_control, m_data, m_encoded};
  FakePipe m_pipe;
};

TEST_F(SendBacklogTest, ControlGoesFirst) {
  queueEncoded("encoded");
  queueData("data");
  queueControl("control");

  EXPECT_TRUE(m_backlog.pump(m_pipe, true));
  EXPECT_EQ(m_pipe.m_sent, (Names{"control", "data", "encoded"}));
  EXPECT_TRUE(m_backlog.isEmpty());
  EXPECT_FALSE(m_backlog.pump(m_pipe, true)) << "there was nothing left to do";
}

TEST_F(SendBacklogTest, OnlyControlGoesOutWhileOffline) {
  queueControl("control");
  queueData("data");
  queueEncoded("encoded");

  EXPECT_TRUE(m_backlog.pump(m_pipe, false));
  EXPECT_EQ(m_pipe.m_sent, (Names{"control"}));
  EXPECT_FALSE(m_backlog.isEmpty());

  m_backlog.pump(m_pipe, true);
  EXPECT_EQ(m_pipe.m_sent, (Names{"control", "data", "encoded"}));
}

TEST_F(SendBacklogTest, AFullPipeHoldsControlAndTheDataBehindIt) {
  queueControl("c1");
  queueControl("c2");
  queueData("data");
  queueEncoded("encoded");
  m_pipe.m_room = 1;

  EXPECT_FALSE(m_backlog.pump(m_pipe, true));
  EXPECT_TRUE(m_backlog.isBlocked());
  EXPECT_FALSE(m_backlog.isEmpty());
  EXPECT_EQ(m_pipe.m_sent, (Names{"c1"}));

  // Later data does not overtake either.
  queueData("later");
  m_pipe.m_room = 10;
  m_backlog.pump(m_pipe, true);
  EXPECT_EQ(m_pipe.m_sent, (Names{"c1", "c2", "data", "later", "encoded"}));
  EXPECT_FALSE(m_backlog.isBlocked());
  EXPECT_EQ(m_pipe.m_dropped, 0);
}

TEST_F(SendBacklogTest, AFullPipeDropsData) {
  queueData("d1");
  queueData("d2");
  queueEncoded("e1");
  m_pipe.m_room = 1;
  m_backlog.pump(m_pipe, true);

  EXPECT_EQ(m_pipe.m_sent, (Names{"d1"}));
  EXPECT_EQ(m_pipe.m_dropped, 2);
  EXPECT_TRUE(m_backlog.isEmpty());
}

// A client that subscribes and then publishes while the worker is between its
// control and data queues.
TEST_F(SendBacklogTest, ControlQueuedMidwayIsNotOvertakenByTheDataAfterIt) {
  m_pipe.m_onSend = [this](const std::string& name) {
    if (name == "first") {
      queueControl("reply-topic");
      queueData("request");
    }
  };
  queueControl("first");

  m_backlog.pump(m_pipe, true);
  EXPECT_EQ(m_pipe.m_sent, (Names{"first"}));
  m_backlog.pump(m_pipe, true);
  EXPECT_EQ(m_pipe.m_sent, (Names{"first", "reply-topic", "request"}));
}

TEST_F(SendBacklogTest, TheOldestControlGoesWhenTooMuchIsHeld) {
  m_pipe.m_room = 0;
  for (std::size_t i = 0; i < SendBacklog::ControlLimit; ++i) {
    queueControl("c" + std::to_string(i));
  }
  m_backlog.pump(m_pipe, true);
  EXPECT_EQ(m_pipe.m_dropped, 0);
  queueControl("newest");
  m_backlog.pump(m_pipe, true);
  EXPECT_EQ(m_pipe.m_dropped, 1);

  m_pipe.m_room = 1000000;
  m_backlog.pump(m_pipe, true);
  EXPECT_EQ(m_pipe.m_sent.size(), SendBacklog::ControlLimit);
  EXPECT_EQ(m_pipe.m_sent.front(), "c1");
  EXPECT_EQ(m_pipe.m_sent.back(), "newest");
}

TEST_F(SendBacklogTest, HeldDataIsBoundedToo) {
  m_pipe.m_room = 0;
  queueControl("control");
  for (std::size_t i = 0; i < SendBacklog::DataLimit; ++i) {
    queueData("data");
  }
  m_backlog.pump(m_pipe, true);
  EXPECT_EQ(m_pipe.m_dropped, 0);
  queueData("newest");
  m_backlog.pump(m_pipe, true);
  EXPECT_EQ(m_pipe.m_dropped, 1);

  m_pipe.m_room = 1000000;
  m_backlog.pump(m_pipe, true);
  EXPECT_EQ(m_pipe.m_sent.size(), SendBacklog::DataLimit + 1);
  EXPECT_EQ(m_pipe.m_sent.back(), "newest");
}

// What a stopping worker does: its goodbye goes out, unsent data does not.
TEST_F(SendBacklogTest, ControlCanBeSentAlone) {
  queueControl("c1");
  queueControl("c2");
  queueData("data");
  m_pipe.m_room = 1;
  EXPECT_FALSE(m_backlog.pumpControl(m_pipe));
  m_pipe.m_room = 10;
  EXPECT_TRUE(m_backlog.pumpControl(m_pipe));
  EXPECT_EQ(m_pipe.m_sent, (Names{"c1", "c2"}));
}
