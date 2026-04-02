#include "ZooKeeperHolder.h"
#include <Poco/LogStream.h>

using namespace zk;

ZooKeeperHolder::~ZooKeeperHolder(){
    if (zh){
        zookeeper_close(zh);
        zh = nullptr;
    }
}

void ZooKeeperHolder::init(const Poco::Util::AbstractConfiguration & config,
                           const std::string & config_name,
                           std::nullptr_t /* logger */){
    std::unique_lock lock(mutex);

    if (zh){
        log.warning("ZooKeeper already initialized");
        return;
    }

    hosts = config.getString(config_name + ".hosts", "localhost:2181");
    int session_timeout = config.getInt(config_name + ".session_timeout_ms", 30000);

    log.information("Initializing ZooKeeper connection to: " + hosts);

    zh = zookeeper_init(hosts.c_str(), &ZooKeeperHolder::watcher,
                       session_timeout, nullptr, this, 0);

    if (!zh){
        throw std::runtime_error("Failed to initialize ZooKeeper connection");
    }

    log.information("ZooKeeper connection initialized");
}

ZooKeeperHolder::UnstorableZookeeperHandler ZooKeeperHolder::getZooKeeper() const{
    std::unique_lock lock(mutex);
    return UnstorableZookeeperHandler(zh);
}

zhandle_t* ZooKeeperHolder::getZooKeeperUnsafe() const{
    std::unique_lock lock(mutex);
    return zh;
}

bool ZooKeeperHolder::isSessionExpired() const{
    if (!zh)
        return true;

    const int state = zoo_state(zh);
    return state == ZOO_EXPIRED_SESSION_STATE;
}

void ZooKeeperHolder::watcher(zhandle_t* /* zzh */, int type, const int state,
                              const char* path, void* context){
    const auto* holder = static_cast<ZooKeeperHolder*>(context);
    if (!holder)
        return;

    if (type == ZOO_SESSION_EVENT){
        if (state == ZOO_CONNECTED_STATE){
            holder->log.information("ZooKeeper connected");
        }
        else if (state == ZOO_EXPIRED_SESSION_STATE){
            holder->log.error("ZooKeeper session expired");
        }
        else if (state == ZOO_CONNECTING_STATE){
            holder->log.information("ZooKeeper connecting...");
        }
    }
}

ZooKeeperHolder::UnstorableZookeeperHandler::UnstorableZookeeperHandler(zhandle_t* zh_): zh(zh_){}
