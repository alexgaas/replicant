#include "Handler.h"
#include "data.h"
#include <Poco/Net/HTTPServerRequest.h>
#include <Poco/Net/HTTPServerResponse.h>
#include <Poco/LogStream.h>
#include <Poco/JSON/Parser.h>
#include <Poco/JSON/Object.h>
#include <Poco/Dynamic/Var.h>
#include <sstream>

SynchronizeRequestHandler::SynchronizeRequestHandler()
    : log(Poco::Logger::get("SynchronizeRequestHandler")){
    log.trace("Synchronize request.");
}

void SynchronizeRequestHandler::handleRequest(
    Poco::Net::HTTPServerRequest & request,
    Poco::Net::HTTPServerResponse & response){
    Poco::LogStream(log).trace() << "Handling synchronize request from "
        << request.clientAddress().toString() << std::endl;

    response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
    response.setContentType("text/plain");

    std::ostream & ostr = response.send();
    ostr << "Ok." << std::endl;
}

ReplicatedDataHandler::ReplicatedDataHandler(Server & server_)
    : server(server_)
    , log(Poco::Logger::get("ReplicatedDataHandler")){}

void ReplicatedDataHandler::handleRequest(
    Poco::Net::HTTPServerRequest & request,
    Poco::Net::HTTPServerResponse & response){
    Poco::LogStream(log).trace() << "Handling replicated data request from "
        << request.clientAddress().toString() << std::endl;

    response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
    response.setContentType("application/json");

    std::ostringstream json;
    json << "{\n";
    json << R"(  "status": "ok",)" << "\n";
    json << R"(  "instance_id": ")" << server.config.getString("instance_id", "unknown") << "\",\n";

    // Read synchronized data (data that has been replicated)
    RawInputDataChunks_t data_chunks;
    {
        Poco::FastMutex::ScopedLock lock(server.status_lock);
        // Copy the synchronized data for reading
        data_chunks = server.synchronized_data;
    }

    // Calculate statistics
    size_t total_chunks = data_chunks.size();
    size_t total_rows = 0;
    size_t total_bytes = 0;

    for (const auto & chunk : data_chunks){
        total_rows += chunk.row_count;
        total_bytes += chunk.raw_input_data.size();
    }

    json << R"(  "chunks": )" << total_chunks << ",\n";
    json << R"(  "total_rows": )" << total_rows << ",\n";
    json << R"(  "total_bytes": )" << total_bytes << ",\n";
    json << R"(  "rows": [)" << "\n";

    // Deserialize and output rows
    bool first_row = true;
    for (const auto & chunk : data_chunks){
        const char * ptr = chunk.raw_input_data.data();
        const char * end = ptr + chunk.raw_input_data.size();

        while (ptr < end){
            InputRow row;
            if (!row.readFromBinary(ptr, end))
                break;

            if (!first_row)
                json << ",\n";
            first_row = false;

            json << "    {\n";
            json << R"(      "timestamp": )" << row.timestamp << ",\n";
            json << R"(      "user_id": )" << row.user_id << ",\n";
            json << R"(      "data": ")" << row.data << "\"\n";
            json << "    }";
        }
    }

    json << "\n  ]\n";
    json << "}\n";

    std::ostream & ostr = response.send();
    ostr << json.str();
}

AddDataHandler::AddDataHandler(Server & server_)
    : server(server_)
    , log(Poco::Logger::get("AddDataHandler")){}

void AddDataHandler::handleRequest(
    Poco::Net::HTTPServerRequest & request,
    Poco::Net::HTTPServerResponse & response){
    Poco::LogStream(log).trace() << "Handling add data request from "
        << request.clientAddress().toString() << std::endl;

    std::string text;

    try{
        // Parse JSON body
        Poco::JSON::Parser parser;
        Poco::Dynamic::Var result = parser.parse(request.stream());

        if (const auto& object = result.extract<Poco::JSON::Object::Ptr>(); object->has("text")){
            text = object->getValue<std::string>("text");
        }
        else{
            response.setStatus(Poco::Net::HTTPResponse::HTTP_BAD_REQUEST);
            response.setContentType("text/plain");
            std::ostream & ostr = response.send();
            ostr << "Missing 'text' field in JSON body" << std::endl;
            return;
        }
    }
    catch (const std::exception & e)
    {
        response.setStatus(Poco::Net::HTTPResponse::HTTP_BAD_REQUEST);
        response.setContentType("text/plain");
        std::ostream & ostr = response.send();
        ostr << "Invalid JSON: " << e.what() << std::endl;
        return;
    }

    // Add data for replication
    static uint64_t counter = 0;
    uint64_t current_id = counter++;

    const InputRow row(
        static_cast<uint64_t>(std::time(nullptr)),
        current_id,
        text
    );

    server.addDataForReplication(row);

    log.information("Added data for replication: " + text);

    response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
    response.setContentType("text/plain");
    std::ostream & ostr = response.send();
    ostr << "Ok." << std::endl;
}

ReplicateHandler::ReplicateHandler(Server & server_)
    : server(server_)
    , log(Poco::Logger::get("ReplicateHandler")){}

void ReplicateHandler::handleRequest(
    Poco::Net::HTTPServerRequest & request,
    Poco::Net::HTTPServerResponse & response){
    Poco::LogStream(log).trace() << "Handling replicate request from "
        << request.clientAddress().toString() << std::endl;

    try{
        // Parse JSON body containing replicated data
        Poco::JSON::Parser parser;
        const Poco::Dynamic::Var result = parser.parse(request.stream());
        const auto& object = result.extract<Poco::JSON::Object::Ptr>();

        if (object->has("rows")){
            const auto rows_array = object->getArray("rows");

            for (size_t i = 0; i < rows_array->size(); ++i){
                const auto row_obj = rows_array->getObject(i);

                const InputRow row(
                    row_obj->getValue<uint64_t>("timestamp"),
                    row_obj->getValue<uint64_t>("user_id"),
                    row_obj->getValue<std::string>("data")
                );

                // Add received data directly to synchronized_data
                RawInputData_t raw_data;
                row.writeToBinary(raw_data);

                Poco::FastMutex::ScopedLock lock(server.status_lock);

                if (server.synchronized_data.empty() ||
                    server.synchronized_data.back().row_count >= 100){
                    server.synchronized_data.emplace_back();
                }

                server.synchronized_data.back().append(1, raw_data);
            }

            log.information("Received and stored " + std::to_string(rows_array->size()) + " replicated rows");
        }

        response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
        response.setContentType("text/plain");
        std::ostream & ostr = response.send();
        ostr << "Ok." << std::endl;
    }
    catch (const std::exception & e){
        log.error("Failed to replicate data: " + std::string(e.what()));

        response.setStatus(Poco::Net::HTTPResponse::HTTP_BAD_REQUEST);
        response.setContentType("text/plain");
        std::ostream & ostr = response.send();
        ostr << "Error: " << e.what() << std::endl;
    }
}
