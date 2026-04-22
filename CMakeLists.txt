cmake_minimum_required(VERSION 3.10)
project(replicant-server)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Poco REQUIRED COMPONENTS Foundation Util Net)

find_package(Boost REQUIRED)

add_subdirectory(libs/zk)
add_definitions(-DWITH_ZOOKEEPER)

# Include directories
include_directories(
    ${CMAKE_CURRENT_SOURCE_DIR}/src
    ${CMAKE_CURRENT_SOURCE_DIR}/libs
    ${Poco_INCLUDE_DIRS}
    ${Boost_INCLUDE_DIRS}
)

# Source files
set(SOURCES
    src/Server.cpp
    src/Handler.cpp
    src/data.cpp
)

# Executable
add_executable(replicant ${SOURCES})

# Define THREADED for multi-threaded ZooKeeper API
target_compile_definitions(replicant PRIVATE THREADED)

# Link libraries
target_link_libraries(replicant
    ${Poco_LIBRARIES}
    Poco::Foundation
    Poco::Util
    Poco::Net
    zk
)

# Set output directory
set_target_properties(replicant PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin
)
