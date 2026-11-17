#ifndef DATA_H
#define DATA_H
#include <algorithm>
#include <stdint.h>
#include <array>
#include <vector>
#include <sys/socket.h>
#include <errno.h>
#include <string.h>
#include <cstring>
#include <cstdint>
#include <iostream>
#include <fstream>
struct DescrTopicPartitionReq {
    std::vector<std::string> topic_names;
};

struct Record {
    std::string key;
    std::string value;
};
class RecordBatch {
public:
    RecordBatch(const std::string& path);
    ~RecordBatch();

    int64_t read_base_offset();
    int32_t read_batch_length();
    int32_t read_partition_leader_epoch();
    int8_t read_magic();
    int32_t read_crc();
    int16_t read_attributes();
private:
    int64_t base_offset_;
    std::ifstream file_;
    std::vector<Record> records_;
};

void append_int16(std::vector<uint8_t>& data, int16_t value);
void append_uint32(std::vector<uint8_t>& data, uint32_t value);
bool send_all(int sockfd, const uint8_t* data, size_t length);
bool recv_all(int sockfd, uint8_t* data, size_t length);

template <typename T>
void append_big_endian(std::vector<uint8_t>& data, T value) {
    size_t num_bytes = sizeof(T);
    for (size_t i = 0; i < num_bytes; i++) {
        data.push_back((value >> (8 * (num_bytes - i - 1))) & 0xFF);
    }
} 

uint32_t read_unsigned_varint(int client_fd);
std::string read_compact_string(int client_fd);
std::vector<uint8_t> uint32_to_unsigned_varint(uint32_t value);

// Request: api version 
std::vector<uint8_t> build_api_version_res_body(int16_t error_code);

// Request: Describe Topic Partitions
std::vector<uint8_t> build_describe_topic_partitions_body(const std::vector<std::string>& topic);
struct DescrTopicPartitionReq  parse_describe_topic_partitions_req(int client_fd); 

template <typename T>
T read_big_endian(const uint8_t* buff) {
    int cnts = sizeof(T);
    T val = 0;
    for (int i = 0; i < cnts; i++) {
        val |= (static_cast<T>(buff[i]) << (8 * (cnts - i - 1)));
    }
    return val;
}

#endif