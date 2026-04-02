#pragma once

#include "Server.h"

#include <Poco/Net/HTTPRequestHandler.h>

#include <Poco/Logger.h>

class SynchronizeRequestHandler final : public Poco::Net::HTTPRequestHandler{
public:
    SynchronizeRequestHandler();

    void handleRequest(
        Poco::Net::HTTPServerRequest & request,
        Poco::Net::HTTPServerResponse & response) override;

private:
    Poco::Logger & log;
};

class ReplicatedDataHandler final : public Poco::Net::HTTPRequestHandler{
public:
    explicit ReplicatedDataHandler(Server & server_);

    void handleRequest(
        Poco::Net::HTTPServerRequest & request,
        Poco::Net::HTTPServerResponse & response) override;

private:
    Server & server;
    Poco::Logger & log;
};

class AddDataHandler final : public Poco::Net::HTTPRequestHandler{
public:
    explicit AddDataHandler(Server & server_);

    void handleRequest(
        Poco::Net::HTTPServerRequest & request,
        Poco::Net::HTTPServerResponse & response) override;

private:
    Server & server;
    Poco::Logger & log;
};

class ReplicateHandler final : public Poco::Net::HTTPRequestHandler{
public:
    explicit ReplicateHandler(Server & server_);

    void handleRequest(
        Poco::Net::HTTPServerRequest & request,
        Poco::Net::HTTPServerResponse & response) override;

private:
    Server & server;
    Poco::Logger & log;
};
