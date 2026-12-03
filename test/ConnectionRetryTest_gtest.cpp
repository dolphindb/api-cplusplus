#include "DolphinDB.h"

#include <gtest/gtest.h>
#include <chrono>

using namespace dolphindb;

TEST(ConnectionRetryTest, RejectsInvalidRetrySettings) {
    DBConnection connection;
    DBConnectionConfig config;
    config.hostName = "127.0.0.1";
    config.port = 1;
    config.tryReconnectNums = 0;
    EXPECT_THROW(connection.connect(config), IllegalArgumentException);

    config.tryReconnectNums = -1;
    config.reconnectIntervalMs = -1;
    EXPECT_THROW(connection.connect(config), IllegalArgumentException);

    config.reconnectIntervalMs = 1000;
    config.netTimeout = 0;
    EXPECT_THROW(connection.connect(config), IllegalArgumentException);

    DBConnectionPoolConfig pool;
    pool.threadNum = 0;
    EXPECT_THROW(DBConnectionPool invalid(pool), IllegalArgumentException);

    DBConnection asyncConnection(false, true);
    config.netTimeout = -1;
    config.enableSCRAM = true;
    EXPECT_THROW(asyncConnection.connect(config), IOException);
}

TEST(ConnectionRetryTest, FiniteSingleNodeInitialConnectStops) {
    DBConnection connection;
    DBConnectionConfig config;
    config.hostName = "127.0.0.1";
    config.port = 1;
    config.reconnect = true;
    config.tryReconnectNums = 2;
    config.reconnectIntervalMs = 25;
    const auto start = std::chrono::steady_clock::now();
    EXPECT_FALSE(connection.connect(config));
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start).count();
    EXPECT_GE(elapsed, 20);
}

TEST(ConnectionRetryTest, FiniteHAInitialConnectStops) {
    DBConnection connection;
    DBConnectionConfig config;
    config.hostName = "127.0.0.1";
    config.port = 1;
    config.highAvailability = true;
    config.highAvailabilitySites.push_back("127.0.0.1:2");
    config.tryReconnectNums = 2;
    config.reconnectIntervalMs = 0;
    EXPECT_FALSE(connection.connect(config));
}
