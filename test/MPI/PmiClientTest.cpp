/**
 * Copyright (c) 2026 Peking University and Peking University
 * Changsha Institute for Computing and Digital Economy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

#include <gtest/gtest.h>
#include <pthread.h>
#include <signal.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <string>
#include <thread>

#include "PMI/Codec.h"
#include "Pmi1Client.h"
#include "Pmi2Client.h"
#include "Transport.h"

namespace {

using crane::pmi::Transport;
using crane::pmi2::Codec;
using crane::pmi2::Fields;

TEST(Pmi2Codec, EscapesAndUnescapesSemicolons) {
  Fields fields{{"cmd", "kvs-put"}, {"key", "escaped"}, {"value", "a;b=c;;d"}};
  auto body = Codec::EncodeFrame(fields);
  ASSERT_TRUE(body);
  EXPECT_NE(body->find("a;;b=c;;;;d"), std::string::npos);
  auto parsed = Codec::ParseFrame(*body);
  ASSERT_TRUE(parsed);
  EXPECT_EQ(parsed->at("value"), "a;b=c;;d");
}

TEST(Pmi2Codec, RejectsDuplicateAndMalformedFields) {
  EXPECT_FALSE(Codec::ParseFrame("cmd=kvs-put;key=a;key=b;"));
  EXPECT_FALSE(Codec::ParseFrame("cmd=kvs-put;malformed;"));
  EXPECT_FALSE(Codec::ParseFrame("key=a;"));
}

TEST(Pmi2Transport, HandlesPartialFrameWrites) {
  int sockets[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
  Transport sender(sockets[0], std::chrono::seconds(1));
  Transport receiver(sockets[1], std::chrono::seconds(1));
  std::atomic send_ok{false};
  std::thread writer(
      [&] { send_ok = sender.SendFrame("cmd=finalize-response;rc=0;"); });
  auto body = receiver.ReceiveFrame();
  writer.join();
  EXPECT_TRUE(send_ok);
  ASSERT_TRUE(body);
  EXPECT_EQ(*body, "cmd=finalize-response;rc=0;");
}

TEST(PmiTransport, PreservesFramesPrefetchedWithTheHandshakeLine) {
  int sockets[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
  Transport sender(sockets[0], std::chrono::seconds(1));
  Transport receiver(sockets[1], std::chrono::seconds(1));
  const std::string body = "cmd=finalize-response;rc=0;";
  std::string header = std::to_string(body.size());
  header.insert(header.begin(), 6 - header.size(), ' ');
  ASSERT_TRUE(sender.SendLine("cmd=response_to_init rc=0\n" + header + body));
  EXPECT_EQ(receiver.ReceiveLine(1024), "cmd=response_to_init rc=0\n");
  EXPECT_EQ(receiver.ReceiveFrame(), body);
}

}  // namespace

TEST(Pmi2Session, SingletonRefillsOutputsAndRejectsInitAfterFinalize) {
  const char* previous = getenv("PMI_FD");
  const std::optional<std::string> saved =
      previous ? std::optional<std::string>(previous) : std::nullopt;
  unsetenv("PMI_FD");
  crane::pmi2::Session session;
  for (int i = 0; i < 2; ++i) {
    int spawned = -1, size = -1, rank = -1, appnum = 99;
    EXPECT_EQ(session.Initialize(&spawned, &size, &rank, &appnum),
              PMI2_SUCCESS);
    EXPECT_EQ(spawned, 0);
    EXPECT_EQ(size, 1);
    EXPECT_EQ(rank, 0);
    EXPECT_EQ(appnum, -1);
  }
  EXPECT_EQ(session.Finalize(), PMI2_SUCCESS);
  int a;
  int b;
  int c;
  int d;
  EXPECT_EQ(session.Initialize(&a, &b, &c, &d), PMI2_ERR_INIT);
  if (saved) setenv("PMI_FD", saved->c_str(), 1);
}

TEST(Pmi2Session, SingletonAbortExitsNonzeroAndAllowsExitCallbackReentry) {
  EXPECT_EXIT(
      {
        unsetenv("PMI_FD");
        auto& session = crane::pmi2::GetSession();
        int a;
        int b;
        int c;
        int d;
        if (session.Initialize(&a, &b, &c, &d) != PMI2_SUCCESS) _exit(20);
        atexit([] { crane::pmi2::GetSession().Finalize(); });
        session.Abort(0, "singleton abort test");
      },
      ::testing::ExitedWithCode(EXIT_FAILURE), "");
}

namespace {
class InterruptPoll {
 public:
  InterruptPoll() {
    struct sigaction action{};
    action.sa_handler = [](int) {};
    sigemptyset(&action.sa_mask);
    sigaction(SIGUSR1, &action, &previous_);
  }
  ~InterruptPoll() { sigaction(SIGUSR1, &previous_, nullptr); }

 private:
  struct sigaction previous_{};
};
}  // namespace

TEST(Pmi2Transport, RetriesInterruptedReadsAndWrites) {
  InterruptPoll signals;
  for (bool write : {false, true}) {
    int sockets[2];
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
    int capacity = 1024;
    ASSERT_EQ(setsockopt(sockets[0], SOL_SOCKET, SO_SNDBUF, &capacity,
                         sizeof(capacity)),
              0);
    Transport sender(sockets[0], std::chrono::seconds(2));
    Transport receiver(sockets[1], std::chrono::seconds(2));
    const std::string body = "cmd=reply;value=" + std::string(32000, 'x') + ';';
    std::optional<std::string> received;
    bool sent = false;
    std::atomic<bool> started{};
    std::thread interrupted([&] {
      started = true;
      if (write)
        sent = sender.SendFrame(body);
      else
        received = receiver.ReceiveFrame();
    });
    while (!started) std::this_thread::yield();
    for (int i = 0; i < 10; ++i) {
      pthread_kill(interrupted.native_handle(), SIGUSR1);
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    if (write)
      received = receiver.ReceiveFrame();
    else
      sent = sender.SendFrame(body);
    interrupted.join();
    EXPECT_TRUE(sent);
    ASSERT_TRUE(received);
    EXPECT_EQ(*received, body);
  }
}

TEST(Pmi2Transport, RepeatedInterruptionsDoNotExtendTheDeadline) {
  InterruptPoll signals;
  int sockets[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
  Transport receiver(sockets[0], std::chrono::seconds(1));
  Transport peer(sockets[1], std::chrono::seconds(1));
  std::atomic<bool> done{};
  bool received = true;
  auto start = std::chrono::steady_clock::now();
  std::thread interrupted([&] {
    received = receiver.ReceiveFrame().has_value();
    done = true;
  });
  while (!done &&
         std::chrono::steady_clock::now() - start < std::chrono::seconds(2)) {
    pthread_kill(interrupted.native_handle(), SIGUSR1);
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  EXPECT_TRUE(done);
  peer.Close();
  interrupted.join();
  EXPECT_FALSE(received);
  EXPECT_LT(std::chrono::steady_clock::now() - start,
            std::chrono::milliseconds(1800));
}

TEST(Pmi2Transport, StalledWriteRespectsTheDeadline) {
  int sockets[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
  int capacity = 1024;
  ASSERT_EQ(setsockopt(sockets[0], SOL_SOCKET, SO_SNDBUF, &capacity,
                       sizeof(capacity)),
            0);
  Transport sender(sockets[0], std::chrono::seconds(1));
  Transport peer(sockets[1], std::chrono::seconds(1));
  std::atomic<bool> done{};
  bool sent = true;
  const auto start = std::chrono::steady_clock::now();
  std::thread writer([&] {
    sent = sender.SendFrame("cmd=reply;value=" + std::string(32000, 'x') + ';');
    done = true;
  });
  while (!done && std::chrono::steady_clock::now() - start <
                      std::chrono::milliseconds(1500))
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  EXPECT_TRUE(done);
  peer.Close();
  writer.join();
  EXPECT_FALSE(sent);
}

TEST(Pmi1Session, SingletonLifecycleKvsAndBufferContract) {
  const char* previous = getenv("PMI_FD");
  const std::optional<std::string> saved =
      previous ? std::optional<std::string>(previous) : std::nullopt;
  unsetenv("PMI_FD");
  crane::pmi1::Session session;
  int spawned, initialized, size;
  EXPECT_EQ(session.Initialized(&initialized), PMI_SUCCESS);
  EXPECT_EQ(initialized, 0);
  EXPECT_EQ(session.Initialize(&spawned), PMI_SUCCESS);
  EXPECT_EQ(spawned, 0);
  EXPECT_EQ(
      session.GetInteger(crane::pmi1::Session::Integer::kCliqueSize, &size),
      PMI_SUCCESS);
  EXPECT_EQ(size, 1);
  EXPECT_EQ(session.GetInteger(crane::pmi1::Session::Integer::kAppnum, &size),
            PMI_SUCCESS);
  EXPECT_EQ(size, 0);
  char name[256], value[32];
  ASSERT_EQ(session.KvsName(name, sizeof(name)), PMI_SUCCESS);
  EXPECT_EQ(session.Put(name, "key", "value"), PMI_SUCCESS);
  EXPECT_EQ(session.Commit(name), PMI_SUCCESS);
  EXPECT_EQ(session.Barrier(), PMI_SUCCESS);
  EXPECT_EQ(session.Get(name, "key", value, 2), PMI_ERR_INVALID_LENGTH);
  EXPECT_EQ(session.Get(name, "key", value, sizeof(value)), PMI_SUCCESS);
  EXPECT_STREQ(value, "value");
  EXPECT_EQ(session.Finalize(), PMI_SUCCESS);
  EXPECT_EQ(session.Initialize(&spawned), PMI_ERR_INIT);
  if (saved) setenv("PMI_FD", saved->c_str(), 1);
}

TEST(Pmi1Session, AbortExitsAfterUnlockingTheSession) {
  EXPECT_EXIT(
      {
        unsetenv("PMI_FD");
        int spawned;
        if (PMI_Init(&spawned) != PMI_SUCCESS) _exit(20);
        atexit([] { PMI_Finalize(); });
        PMI_Abort(17, "singleton abort");
      },
      ::testing::ExitedWithCode(17), "");
}
