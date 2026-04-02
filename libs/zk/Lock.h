#pragma once

#include "ZooKeeperHolder.h"
#include <Poco/Logger.h>
#include <string>

namespace zk{
    class Lock{
    public:
        Lock(
            ZooKeeperHolderPtr zookeeper_holder_,
            const std::string & lock_prefix_,
            const std::string & lock_name_,
            std::string  lock_message_ = "",
            bool create_parent_path_ = false);

        Lock(const Lock &) = delete;
        Lock(Lock && lock) = default;
        Lock & operator=(const Lock &) = delete;

        ~Lock();

        enum Status{
            UNLOCKED,
            LOCKED_BY_ME,
            LOCKED_BY_OTHER,
        };

        /// Check if ephemeral node is created and who owns it
        [[nodiscard]] Status tryCheck() const;

        void unlock();

        bool tryLock();

        /// Path to lock node in zookeeper
        const std::string & getPath() { return lock_path; }

    private:
        bool createParentPath(zhandle_t* zh, const std::string & path) const;

        ZooKeeperHolderPtr zookeeper_holder;
        std::string lock_path;
        std::string lock_message;
        bool locked_by_me;
        int64_t my_session_id;
        Poco::Logger & log;
    };
}
