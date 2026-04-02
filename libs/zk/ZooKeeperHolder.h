#pragma once

#include <boost/noncopyable.hpp>
#include <zookeeper/zookeeper.h>
#include <memory>
#include <mutex>
#include <Poco/Logger.h>
#include <Poco/Util/AbstractConfiguration.h>

namespace zk{

class Lock;

class ZooKeeperHolder : public boost::noncopyable{
    friend class Lock;

protected:
    class UnstorableZookeeperHandler;

public:
    ZooKeeperHolder() = default;
    ~ZooKeeperHolder();

    /// Initialize ZooKeeper connection
    void init(const Poco::Util::AbstractConfiguration & config,
              const std::string & config_name,
              std::nullptr_t /* logger */);

    /// Check if initialized
    bool isInitialized() const { return zh != nullptr; }

    UnstorableZookeeperHandler getZooKeeper() const;

    bool isSessionExpired() const;

    zhandle_t* getZooKeeperUnsafe() const;

protected:
    /// Handler for counting references to ZooKeeper
    class UnstorableZookeeperHandler
    {
    public:
        explicit UnstorableZookeeperHandler(zhandle_t* zh_);

        explicit operator bool() const { return zh != nullptr; }
        bool operator==(std::nullptr_t) const { return zh == nullptr; }
        bool operator!=(std::nullptr_t) const { return !(*this == nullptr); }

        zhandle_t* get() { return zh; }
        [[nodiscard]] const zhandle_t* get() const { return zh; }

    private:
        zhandle_t* zh;
    };

private:
    mutable std::mutex mutex;
    zhandle_t* zh = nullptr;
    std::string hosts;

    Poco::Logger & log = Poco::Logger::get("ZooKeeperHolder");

    static void watcher(zhandle_t* zzh, int type, int state, const char* path, void* context);
};

using ZooKeeperHolderPtr = std::shared_ptr<ZooKeeperHolder>;

}
