#pragma once

#include <deque>
#include <utility>
#include <vector>
#include <string>
#include <algorithm>

typedef std::vector<char> RawInputData_t;

/// Raw data chunk to send another replica
struct RawInputDataChunk{

    RawInputDataChunk(): row_count(0) {}

    void append(size_t rows, const RawInputData_t & data){
        row_count += rows;
        raw_input_data.insert(raw_input_data.end(), data.begin(), data.end());
    }

    void swap(RawInputDataChunk & that) noexcept{
        std::swap(row_count, that.row_count);
        raw_input_data.swap(that.raw_input_data);
    }

    size_t row_count;
    RawInputData_t raw_input_data;
};

typedef std::deque<RawInputDataChunk> RawInputDataChunks_t;

/// Simple struct to show data replication
struct InputRow{

    uint64_t timestamp;
    uint64_t user_id;
    std::string data;

    InputRow(): timestamp(0), user_id(0){}

    InputRow(uint64_t ts, uint64_t uid, std::string  d): timestamp(ts), user_id(uid), data(std::move(d)){}

    /// Serialize to binary format
    void writeToBinary(RawInputData_t & buffer) const{
        // Simple binary serialization
        const auto ts_ptr = reinterpret_cast<const char*>(&timestamp);
        buffer.insert(buffer.end(), ts_ptr, ts_ptr + sizeof(timestamp));

        const auto uid_ptr = reinterpret_cast<const char*>(&user_id);
        buffer.insert(buffer.end(), uid_ptr, uid_ptr + sizeof(user_id));

        const size_t data_size = data.size();
        const auto size_ptr = reinterpret_cast<const char*>(&data_size);
        buffer.insert(buffer.end(), size_ptr, size_ptr + sizeof(data_size));

        buffer.insert(buffer.end(), data.begin(), data.end());
    }

    /// Deserialize from binary format
    bool readFromBinary(const char * & ptr, const char * end){
        if (ptr + sizeof(timestamp) > end)
            return false;
        timestamp = *reinterpret_cast<const uint64_t*>(ptr);
        ptr += sizeof(timestamp);

        if (ptr + sizeof(user_id) > end)
            return false;
        user_id = *reinterpret_cast<const uint64_t*>(ptr);
        ptr += sizeof(user_id);

        if (ptr + sizeof(size_t) > end)
            return false;
        size_t data_size = *reinterpret_cast<const size_t*>(ptr);
        ptr += sizeof(size_t);

        if (ptr + data_size > end)
            return false;
        data.assign(ptr, ptr + data_size);
        ptr += data_size;

        return true;
    }
};
