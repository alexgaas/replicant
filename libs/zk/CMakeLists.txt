# ZooKeeper Library
cmake_minimum_required(VERSION 3.10)

# Find required packages
find_package(Poco REQUIRED COMPONENTS Foundation Util Net)
find_package(Boost REQUIRED)

# Find system ZooKeeper library
find_path(ZOOKEEPER_INCLUDE_DIR zookeeper/zookeeper.h
    HINTS /opt/homebrew/include /usr/local/include /usr/include)
find_library(ZOOKEEPER_LIBRARY NAMES zookeeper_mt
    HINTS /opt/homebrew/lib /usr/local/lib /usr/lib)

if(NOT ZOOKEEPER_INCLUDE_DIR OR NOT ZOOKEEPER_LIBRARY)
    message(FATAL_ERROR "ZooKeeper library not found. Install with: brew install zookeeper")
endif()

message(STATUS "Found ZooKeeper: ${ZOOKEEPER_LIBRARY}")
message(STATUS "ZooKeeper include dir: ${ZOOKEEPER_INCLUDE_DIR}")

# Library sources
set(ZK_SOURCES
    ZooKeeperHolder.cpp
    Lock.cpp
)

# Library headers
set(ZK_HEADERS
    ZooKeeperHolder.h
    Lock.h
)

# Create static library
add_library(zk STATIC ${ZK_SOURCES})

# Define THREADED for ZooKeeper multi-threaded API
target_compile_definitions(zk PRIVATE THREADED)

# Include directories for library users
target_include_directories(zk PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/..
    ${ZOOKEEPER_INCLUDE_DIR}
    ${Poco_INCLUDE_DIRS}
    ${Boost_INCLUDE_DIRS}
)

# Link libraries
target_link_libraries(zk PUBLIC
    ${POCO_LIBRARIES}
    Poco::Foundation
    Poco::Util
    Poco::Net
    ${Boost_LIBRARIES}
    ${ZOOKEEPER_LIBRARY}
)

# Set C++ standard
set_property(TARGET zk PROPERTY CXX_STANDARD 17)
