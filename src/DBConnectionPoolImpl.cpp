#include "DBConnectionPoolImpl.h"
#include "AsynWorker.h"
#include "Concurrent.h"
#include "Constant.h"
#include "DolphinDB.h"
#include "Exceptions.h"
#include "SmartPointer.h"
#include "SysIO.h"
#include "Types.h"

#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace dolphindb {

namespace {
DBConnectionConfig connectionConfig(const DBConnectionPoolConfig &pool, const std::string &host, int port) {
    DBConnectionConfig config;
    config.hostName = host;
    config.port = port;
    config.userId = pool.userId;
    config.password = pool.password;
    config.initialScript = pool.initialScript;
    config.enableSSL = pool.enableSSL;
    config.compress = pool.compress;
    config.python = pool.python;
    config.enableSCRAM = pool.enableSCRAM;
    config.highAvailability = pool.highAvailability;
    config.highAvailabilitySites = pool.highAvailabilitySites;
    config.keepAliveTime = pool.keepAliveTime;
    config.netTimeout = pool.netTimeout;
    config.reconnect = pool.reconnect;
    config.loadBalance = pool.loadBalance && pool.highAvailability;
    config.tryReconnectNums = pool.tryReconnectNums;
    config.reconnectIntervalMs = pool.reconnectIntervalMs;
    return config;
}
} // namespace

DBConnectionPoolImpl::DBConnectionPoolImpl(const DBConnectionPoolConfig &config) :shutDownFlag_(
        false), queue_(new SynchronizedQueue<Task>){
    if (config.threadNum <= 0)
        throw IllegalArgumentException(DDB_FUNCNAME, "threadNum must be greater than 0.");
    latch_ = new CountDownLatch(config.threadNum);
    std::vector<std::pair<std::string, int>> entryPoints;
    if (!config.loadBalance) {
        entryPoints.emplace_back(config.hostName, config.port);
    } else {
        // Preserve the pool's round-robin distribution for both HA and non-HA connections.
        DBConnection entryPoint(config.enableSSL, false, config.keepAliveTime, config.compress, config.python,
                                false, config.enableSCRAM);
        bool ret = entryPoint.connect(connectionConfig(config, config.hostName, config.port));
        if (!ret)
            throw IOException("Failed to connect to " + config.hostName + ":" + std::to_string(config.port));
        ConstantSP nodes = entryPoint.run("rpc(getControllerAlias(), getClusterLiveDataNodes{false})");
        INDEX nodeCount = nodes->size();
        if (nodeCount == 0)
            throw IOException("No live data nodes are available for load balancing.");
        for (INDEX i = 0; i < nodeCount; i++) {
            std::string fields = nodes->getString(i);
            size_t p = fields.find(':');
            if (p == std::string::npos)
                throw RuntimeException("Invalid data node address: " + fields);
            entryPoints.emplace_back(fields.substr(0, p), std::atoi(fields.substr(p + 1).c_str()));
        }
    }

    for (int i = 0; i < config.threadNum; i++) {
        const auto &entryPoint = entryPoints[i % entryPoints.size()];
        auto conn = std::make_shared<DBConnection>(config.enableSSL, false, config.keepAliveTime, config.compress,
                                                    config.python, false, config.enableSCRAM);
        bool ret = conn->connect(connectionConfig(config, entryPoint.first, entryPoint.second));
        if (!ret)
            throw IOException("Failed to connect to " + entryPoint.first + ":" + std::to_string(entryPoint.second));
        workers_.push_back(new Thread(new AsynWorker(*this, latch_, conn, queue_, taskStatus_, entryPoint.first, config.userId, config.password)));
        workers_.back()->start();
    }
}

} // namespace dolphindb
