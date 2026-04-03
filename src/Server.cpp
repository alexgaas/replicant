#include "Server.h"
#include "Handler.h"

#include <iostream>
#include <sstream>
#include <ctime>

#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/HTTPServerParams.h>
#include <Poco/Net/HTTPServerRequest.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPClientSession.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/URI.h>
#include <Poco/ThreadPool.h>
#include <Poco/LogStream.h>

#include <zk/Lock.h>
#include <zk/ZooKeeperHolder.h>

#include <boost/asio/post.hpp>

bool Server::checkIfNeedToSynchronizeReplicas(){
    if (!synchronize_replicas_lock.tryLock())
        return false;

    Poco::FastMutex::ScopedLock check_need_to_synchronize(status_lock);

    // Check if there's data to synchronize
    if (!replica_synchronization_data.empty())
        return true;

    // If no data to sync, unlock and return false
    synchronize_replicas_lock.unlock();
    return false;
}

void Server::synchronizeReplicasTask(){
    log->information("Synchronizing replicas with lock");

    // Extract data to synchronize
    RawInputDataChunks_t data_to_sync;
    {
        Poco::FastMutex::ScopedLock lock(status_lock);
        data_to_sync.swap(replica_synchronization_data);
    }

    if (data_to_sync.empty()){
        log->information("No data to synchronize");
        synchronize_replicas_lock.unlock();
        return;
    }

    size_t total_rows = 0;
    size_t total_bytes = 0;
    for (const auto & chunk : data_to_sync){
        total_rows += chunk.row_count;
        total_bytes += chunk.raw_input_data.size();
    }

    log->information("Synchronizing " + std::to_string(total_rows) + " rows, "
        + std::to_string(total_bytes) + " bytes");

    if (!zookeeper_holder || !zookeeper_holder->isInitialized()){
        log->error("ZooKeeper not initialized, cannot perform synchronization");

        // Put data back for next attempt
        Poco::FastMutex::ScopedLock lock(status_lock);
        for (auto & chunk : data_to_sync){
            replica_synchronization_data.push_back(std::move(chunk));
        }

        synchronize_replicas_lock.unlock();
        return;
    }

    // Create distributed lock for synchronization
    try{
        const auto zk_lock = std::make_unique<zk::Lock>(
            zookeeper_holder,
            zk_lock_prefix,
            "synchronize",
            "Replicant server synchronization",
            true  // create_parent_path
        );

        if (zk_lock->tryLock()){
            log->information("ZooKeeper lock acquired, performing synchronization");

            // Write data to ZooKeeper replication log
            try{
                if (auto zh = zookeeper_holder->getZooKeeperUnsafe()){
                    // Ensure log path exists
                    std::string log_path = zk_lock_prefix + "/log";
                    int rc = zoo_create(zh, log_path.c_str(), nullptr, 0,
                        &ZOO_OPEN_ACL_UNSAFE, 0, nullptr, 0);
                    if (rc != ZOK && rc != ZNODEEXISTS){
                        log->warning("Failed to create ZK log path: " + std::string(zerror(rc)));
                    }

                    // Write each chunk as a sequential node
                    for (const auto & chunk : data_to_sync){
                        std::string entry_path = log_path + "/entry-";
                        char created_path[512];

                        rc = zoo_create(zh, entry_path.c_str(),
                            chunk.raw_input_data.data(),
                            chunk.raw_input_data.size(),
                            &ZOO_OPEN_ACL_UNSAFE,
                            ZOO_SEQUENCE,
                            created_path,
                            sizeof(created_path));

                        if (rc == ZOK){
                            log->information("Wrote " + std::to_string(chunk.row_count) +
                                " rows to ZK: " + std::string(created_path));
                        }
                        else{
                            log->error("Failed to write to ZK log: " + std::string(zerror(rc)));
                        }
                    }

                    log->information("Data synchronized to ZooKeeper log");
                }
            }
            catch (const std::exception & e){
                log->error("Exception writing to ZK log: " + std::string(e.what()));
            }

            log->information("Synchronization complete with ZK lock");
        }
        else{
            if (auto status = zk_lock->tryCheck(); status == zk::Lock::LOCKED_BY_OTHER){
                log->warning("Could not acquire ZK lock, synchronization already in progress by another process");

                // Put data back for next attempt
                Poco::FastMutex::ScopedLock lock(status_lock);
                for (auto & chunk : data_to_sync){
                    replica_synchronization_data.push_back(std::move(chunk));
                }
            }
            else{
                log->warning("Could not acquire ZK lock, status: " + std::to_string(status));
            }
        }
    }
    catch (const std::exception & e){
        log->error("Exception in ZK lock handling: " + std::string(e.what()));

        // Put data back for next attempt
        Poco::FastMutex::ScopedLock lock(status_lock);
        for (auto & chunk : data_to_sync){
            replica_synchronization_data.push_back(std::move(chunk));
        }
    }

    // Move synchronized data to storage for visibility
    {
        Poco::FastMutex::ScopedLock lock(status_lock);
        for (auto & chunk : data_to_sync){
            synchronized_data.push_back(chunk);
        }
    }

    // Send data to other replica instances
    std::string replica_url = config.getString("replica_url", "");
    log->information("Replica URL from config: '" + replica_url + "'");
    if (!replica_url.empty()){
        try{
            // Deserialize data to send
            std::ostringstream json;
            json << "{\"rows\":[";

            bool first_row = true;
            for (const auto & chunk : data_to_sync){
                const char * ptr = chunk.raw_input_data.data();
                const char * end = ptr + chunk.raw_input_data.size();

                while (ptr < end){
                    InputRow row;
                    if (!row.readFromBinary(ptr, end))
                        break;

                    if (!first_row)
                        json << ",";
                    first_row = false;

                    json << "{\"timestamp\":" << row.timestamp
                         << ",\"user_id\":" << row.user_id
                         << ",\"data\":\"" << row.data << "\"}";
                }
            }

            json << "]}";

            // Send HTTP POST to replica
            Poco::URI uri(replica_url + "/replicate");
            Poco::Net::HTTPClientSession session(uri.getHost(), uri.getPort());
            Poco::Net::HTTPRequest req(Poco::Net::HTTPRequest::HTTP_POST, uri.getPathAndQuery());
            req.setContentType("application/json");
            req.setContentLength(json.str().length());

            std::ostream& os = session.sendRequest(req);
            os << json.str();

            Poco::Net::HTTPResponse res;
            session.receiveResponse(res);

            if (res.getStatus() == Poco::Net::HTTPResponse::HTTP_OK){
                log->information("Successfully replicated data to " + replica_url);
            }
            else{
                log->warning("Failed to replicate to " + replica_url + ": " + std::to_string(res.getStatus()));
            }
        }
        catch (const std::exception & e){
            log->error("Exception during replication: " + std::string(e.what()));
        }
    }

    synchronize_replicas_lock.unlock();
    log->information("Done synchronizing replicas.");
}

void Server::synchronizeWithLock(){
    boost::asio::post(service_thread_pool, [this]() {
        synchronizeReplicasTask();
    });
}

void Server::addDataForReplication(const InputRow & row){
    RawInputData_t raw_data;
    row.writeToBinary(raw_data);

    Poco::FastMutex::ScopedLock lock(status_lock);

    // Add to existing chunk or create new one
    if (replica_synchronization_data.empty() ||
        replica_synchronization_data.back().row_count >= 100)  // Max 100 rows per chunk
    {
        replica_synchronization_data.emplace_back();
    }

    replica_synchronization_data.back().append(1, raw_data);
}

Poco::Net::HTTPRequestHandler * RequestHandlerFactory::createRequestHandler(const Poco::Net::HTTPServerRequest & request){
    Poco::LogStream(log).trace() << "Request. "
        << "Method: " << request.getMethod()
        << ", Address: " << request.clientAddress().toString()
        << ", User-Agent: " << (request.has("User-Agent") ? request.get("User-Agent") : "none") << std::endl;

    if (request.getURI() == "/add_data"){
        if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_POST){
            // Handle POST with JSON body (custom text)
            return new AddDataHandler(server);
        }
    }
    if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_GET && request.getURI() == "/synchronize"){
        // Check if synchronization is needed and schedule if so
        if (server.checkIfNeedToSynchronizeReplicas())
            server.synchronizeWithLock();

        return new SynchronizeRequestHandler();
    }
    if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_GET && request.getURI() == "/replicated_data"){
        // Return replicated data for testing
        return new ReplicatedDataHandler(server);
    }
    if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_POST && request.getURI() == "/replicate"){
        // Receive replicated data from another instance
        return new ReplicateHandler(server);
    }
    if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_GET)
        return new SynchronizeRequestHandler();
    return nullptr;
}

int Server::main(const std::vector<std::string>& /*args*/){
    log = &Poco::Logger::get("Server");

    thread_count = config.getInt("thread_count", 8);

    const std::string port = config.getString("port", "8080");

    /// Initialize ZooKeeper
    try{
        if (config.has("zookeeper.hosts")){
            log->information("Initializing ZooKeeper connection");
            zookeeper_holder = std::make_shared<zk::ZooKeeperHolder>();

            // Initialize with config section "zookeeper"
            zookeeper_holder->init(config, "zookeeper", nullptr);

            zk_lock_prefix = config.getString("lock_prefix", "/replicant-server/locks");
            zk_serialize_lock_path = zk_lock_prefix + "/serialize";

            log->information("ZooKeeper initialized, lock prefix: " + zk_lock_prefix);
        }
        else{
            log->warning("ZooKeeper not configured, running without distributed coordination");
            zk_lock_prefix = config.getString("lock_prefix", "/replicant-server/locks");
        }
    }
    catch (const std::exception & e){
        log->error("Failed to initialize ZooKeeper: " + std::string(e.what()));
        log->warning("Continuing without ZooKeeper support");
        zk_lock_prefix = config.getString("lock_prefix", "/replicant-server/locks");
    }

    /// Initialize thread pools
    thread_pool.~thread_pool();
    new (&thread_pool) boost::asio::thread_pool(thread_count);

    service_thread_pool.~thread_pool();
    new (&service_thread_pool) boost::asio::thread_pool(1);

    Poco::Net::ServerSocket socket(Poco::Net::SocketAddress("0.0.0.0:" + port));
    auto * params = new Poco::Net::HTTPServerParams;

    params->setTimeout(Poco::Timespan(config.getInt("timeout", 60), 0));
    params->setServerName("replicant");
    params->setMaxQueued(128);
    params->setMaxThreads(config.getInt("max_threads", 128));

    Poco::ThreadPool server_pool(2, config.getInt("max_threads", 128));

    pserver = new Poco::Net::HTTPServer(
        new RequestHandlerFactory(*this),
        server_pool,
        socket,
        params);

    pserver->start();
    log->information("Server started on port " + port);

    waitForTerminationRequest();

    log->information("Stopping server...");
    pserver->stop();

    service_thread_pool.join();

    return EXIT_OK;
}

POCO_SERVER_MAIN(Server);
