#pragma once

#include <string>

#include <Poco/Util/Application.h>
#include <Poco/Util/ServerApplication.h>

#include <Poco/Net/HTTPServer.h>
#include <Poco/Net/HTTPRequestHandlerFactory.h>
#include <Poco/Net/HTTPServerParams.h>

#include <Poco/Logger.h>
#include <Poco/Mutex.h>

#include <boost/asio/thread_pool.hpp>

#include "data.h"

#include <zk/ZooKeeperHolder.h>

class Server;

class RequestHandlerFactory final : public Poco::Net::HTTPRequestHandlerFactory{
    Server & server;
    Poco::Logger & log;

public:
    explicit RequestHandlerFactory(Server & server_)
        : server(server_), log(Poco::Logger::get("RequestHandlerFactory")){}

    Poco::Net::HTTPRequestHandler * createRequestHandler(const Poco::Net::HTTPServerRequest & request) override;
};

class Server final : public Poco::Util::ServerApplication{
    Poco::Logger * log{};

public:
    Poco::Util::LayeredConfiguration & config;
    Poco::SharedPtr<Poco::Net::HTTPServer> pserver;

    /// Thread pool for parallel request processing
    boost::asio::thread_pool thread_pool;

    /// Thread pool for service tasks
    boost::asio::thread_pool service_thread_pool;

    Poco::FastMutex global_lock;
    Poco::FastMutex status_lock;
    /// Mutex for replicas sync
    Poco::FastMutex synchronize_replicas_lock;

    unsigned thread_count;

    /// Data for replication btw instances
    RawInputDataChunks_t replica_synchronization_data;

    /// Synchronized data (kept after sync for visibility)
    RawInputDataChunks_t synchronized_data;

    /// ZooKeeper holder for distributed coordination
    zk::ZooKeeperHolderPtr zookeeper_holder;
    std::string zk_lock_prefix;

    Server()
        : config(instance().config()),
        thread_pool(1),
        service_thread_pool(1),
        thread_count(1){}

    bool checkIfNeedToSynchronizeReplicas();
    void synchronizeWithLock();
    void synchronizeReplicasTask();

    /// Add data to replication queue
    void addDataForReplication(const InputRow & row);

private:
    std::string zk_serialize_lock_path;

protected:
    void initialize(Application & self) override{
        ServerApplication::initialize(self);

        // Load config file if specified as second argument (first is program name)
        const std::vector<std::string>& args = self.argv();
        logger().information("Number of args: " + std::to_string(args.size()));
        if (args.size() > 1){
            logger().information("Config file arg: " + args[1]);
            if (args[1].find(".properties") != std::string::npos){
                try{
                    loadConfiguration(args[1]);
                    logger().information("Loaded configuration from: " + args[1]);
                }
                catch (const std::exception & e){
                    logger().error("Failed to load configuration: " + std::string(e.what()));
                }
            }
        }

        logger().information("starting up");
    }

    void uninitialize() override{
        logger().information("shutting down");
        ServerApplication::uninitialize();
    }

    int main(const std::vector<std::string>& args) override;
};
