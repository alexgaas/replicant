#include "Lock.h"
#include <Poco/LogStream.h>

#include <utility>

using namespace zk;

Lock::Lock(
    ZooKeeperHolderPtr zookeeper_holder_,
    const std::string & lock_prefix_,
    const std::string & lock_name_,
    std::string  lock_message_,
    const bool create_parent_path_)
    : zookeeper_holder(std::move(zookeeper_holder_))
    , lock_path(lock_prefix_ + "/" + lock_name_)
    , lock_message(std::move(lock_message_))
    , locked_by_me(false)
    , my_session_id(0)
    , log(Poco::Logger::get("zk::Lock")){

    auto zh_handler = zookeeper_holder->getZooKeeper();
    if (!zh_handler){
        log.error("ZooKeeper not initialized");
        return;
    }

    zhandle_t* zh = zh_handler.get();
    const clientid_t* client_id = zoo_client_id(zh);
    if (client_id)
        my_session_id = client_id->client_id;

    if (create_parent_path_)
        createParentPath(zh, lock_prefix_);

    // Create parent path if it doesn't exist
    char buffer[1024];
    const int rc = zoo_create(zh, lock_prefix_.c_str(), "", 0,
                       &ZOO_OPEN_ACL_UNSAFE, 0, buffer, sizeof(buffer));

    if (rc != ZOK && rc != ZNODEEXISTS){
        log.error("Failed to create parent path: " + lock_prefix_);
    }
}

Lock::~Lock(){
    try{
        unlock();
    }
    catch (...){
        // Suppress exceptions in destructor
    }
}

bool Lock::createParentPath(zhandle_t* zh, const std::string & path) const {
    size_t pos = 1;
    while ((pos = path.find('/', pos)) != std::string::npos){
        std::string parent = path.substr(0, pos);
        char buffer[1024];
        const int rc = zoo_create(zh, parent.c_str(), "", 0,
                           &ZOO_OPEN_ACL_UNSAFE, 0, buffer, sizeof(buffer));

        if (rc != ZOK && rc != ZNODEEXISTS)
        {
            log.warning("Failed to create parent: " + parent);
            return false;
        }
        pos++;
    }
    return true;
}

bool Lock::tryLock(){
    auto zh_handler = zookeeper_holder->getZooKeeper();
    if (!zh_handler){
        log.error("ZooKeeper not initialized");
        return false;
    }

    zhandle_t* zh = zh_handler.get();

    // Check if already locked by me
    if (locked_by_me){
        Status status = tryCheck();
        if (status != LOCKED_BY_ME){
            locked_by_me = false;
        }
        return locked_by_me;
    }

    // Try to create ephemeral node
    char buffer[1024];
    int rc = zoo_create(zh, lock_path.c_str(), lock_message.c_str(),
                       lock_message.length(), &ZOO_OPEN_ACL_UNSAFE,
                       ZOO_EPHEMERAL, buffer, sizeof(buffer));

    if (rc == ZOK){
        locked_by_me = true;
        log.information("Lock acquired: " + lock_path);
        return true;
    }
    if (rc == ZNODEEXISTS){
        log.information("Lock already exists: " + lock_path);
        return false;
    }
    log.error("Failed to create lock node: " + std::to_string(rc));
    return false;
}

void Lock::unlock(){
    if (!locked_by_me)
        return;

    auto zh_handler = zookeeper_holder->getZooKeeper();
    if (!zh_handler){
        locked_by_me = false;
        return;
    }

    zhandle_t* zh = zh_handler.get();

    // Check if we still own the lock
    if (const Status status = tryCheck(); status == LOCKED_BY_ME){
        if (const int rc = zoo_delete(zh, lock_path.c_str(), -1); rc == ZOK){
            log.information("Lock released: " + lock_path);
        }
        else if (rc != ZNONODE){
            log.error("Failed to delete lock node: " + std::to_string(rc));
        }
    }

    locked_by_me = false;
}

Lock::Status Lock::tryCheck() const{
    auto zh_handler = zookeeper_holder->getZooKeeper();
    if (!zh_handler)
        return UNLOCKED;

    zhandle_t* zh = zh_handler.get();

    Stat stat{};

    if (const int rc = zoo_exists(zh, lock_path.c_str(), 0, &stat); rc == ZOK){
        // Node exists, check if we own it
        if (stat.ephemeralOwner == my_session_id){
            return LOCKED_BY_ME;
        }
        return LOCKED_BY_OTHER;
    }
    else {
        if (rc == ZNONODE){
            return UNLOCKED;
        }
        log.error("Failed to check lock status: " + std::to_string(rc));
        return UNLOCKED;
    }
}
