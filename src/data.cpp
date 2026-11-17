#include "../include/data.h"
#include <cstdint>
#include <vector>



void append_uint32(std::vector<uint8_t>& data, uint32_t value) {
    data.push_back((value >> 24) & 0xff);
    data.push_back((value >> 16) & 0xff);
    data.push_back((value >> 8) & 0xff);
    data.push_back((value) & 0xff);
}

void append_int16(std::vector<uint8_t>& data, int16_t value) {
    data.push_back((value >> 8) & 0xff);
    data.push_back((value) & 0xff);
}

bool send_all(int sockfd, const uint8_t* buffer, size_t length) { 
    ssize_t sent = 0;
    while (sent < length) {
        ssize_t n = send(sockfd, buffer + sent, length - sent, 0);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            std::cerr << "send error: " << strerror(errno) << std::endl;
            return false;
        }
        if (n == 0) {
            std::cerr << "send error: peer closed connection" << std::endl;
            return false;
        }
        sent += n;
    }
    return true;
}

bool recv_all(int fd, uint8_t *buffer, size_t length) { 
    size_t received = 0;
    while (received < length) { 
        ssize_t n = recv(fd, buffer + received, length - received, 0);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            std::cerr << "recv error: " << strerror(errno) << std::endl;
            return false;
        }
        if (n == 0) {
            std::cerr << "connection closed" << std::endl;
            return false;
        }
        received += n;
    }
    return true;
}

uint32_t read_unsigned_varint(int client_fd) {
    uint32_t req_length_varint = 0;
    for (int i = 0; i < 5; i++) {
        uint8_t byte;
        recv_all(client_fd, &byte, 1);
        // TODO: handle the invalid varint
        req_length_varint |= ((byte & 0x7f) << (i * 7));
        if ((byte & 0x80) == 0) {
            break;
        }
    }
    return req_length_varint;
}

std::string read_compact_string(int client_fd) {
    std::vector<uint8_t> topic_name_buff;
    uint32_t topic_name_len = read_unsigned_varint(client_fd) - 1;
    std::cout << "topic_name_len: " << topic_name_len << std::endl;
    topic_name_buff.resize(topic_name_len);
    recv_all(client_fd, topic_name_buff.data(), topic_name_len);
    return std::string(topic_name_buff.begin(), topic_name_buff.end());
}

std::vector<uint8_t> uint32_to_unsigned_varint(uint32_t value) {
    std::vector<uint8_t> bytes;
    do {
        uint8_t byte = value & 0x7F;
        
        value >>= 7;
        if (value != 0) {
            byte |= 0x80;
        }
        bytes.push_back(byte);
    } while (value != 0);
    return bytes;
}

std::vector<uint8_t> build_describe_topic_partitions_body(const std::vector<std::string>& topic_names) {
    // DescribeTopicPartitions Body
    std::vector<uint8_t> deribe_topic_partitions_response_body;
    //     1 throttle_time_ms (INT32)
    append_big_endian<int32_t>(deribe_topic_partitions_response_body, (int32_t)0);
    //     2 topics (COMPACT_ARRAY)
    //       | length(ussigned varint) | length Ts |
    std::vector<uint8_t> topics;
    uint32_t topics_array_length = topic_names.size() + 1;
    std::vector<uint8_t> topics_array_len_bytes = uint32_to_unsigned_varint(topics_array_length);
    topics.insert(topics.end(), topics_array_len_bytes.begin(), topics_array_len_bytes.end());
    // Each topic in the topics array contains:
    // | error_code | topic_name | topic_id | is_internal | partitions | topic_authorized_operations | TAG_BUFFER |
    for (auto topic_name : topic_names) {
        std::vector<uint8_t> topic;
        // error_code
        append_big_endian<int16_t>(topic, (int16_t)3); 

        // topic_name: compact string
        uint32_t str_len = topic_name.size() + 1;
        std::vector<uint8_t> str_len_buf = uint32_to_unsigned_varint(str_len);
        std::vector<uint8_t> str_buf(topic_name.begin(), topic_name.end());
        topic.insert(topic.end(), str_len_buf.begin(), str_len_buf.end());
        topic.insert(topic.end(), str_buf.begin(), str_buf.end());

        // topic_id
        std::array<uint8_t, 16> uuid{};
        topic.insert(topic.end(), uuid.begin(), uuid.end());

        // is_internel
        append_big_endian<uint8_t>(topic, (uint8_t)0);

        // partitions
        append_big_endian<uint8_t>(topic, (uint8_t)1);

        // topic_authorized_operations
        append_big_endian<uint32_t>(topic, (uint32_t)0);

        // tag_buffer
        append_big_endian<uint8_t>(topic, (uint8_t)0);

        topics.insert(topics.end(), topic.begin(), topic.end());
    }
    deribe_topic_partitions_response_body.insert(deribe_topic_partitions_response_body.end(), topics.begin(), topics.end());
    //     3 next_cursor
    append_big_endian<int8_t>(deribe_topic_partitions_response_body, (int8_t)-1);
    //     4 tag_buffer
    append_big_endian<uint8_t>(deribe_topic_partitions_response_body, (uint8_t)0);

    return deribe_topic_partitions_response_body;
}

struct DescrTopicPartitionReq  parse_describe_topic_partitions_req(int client_fd) {
    // receive DescribeTopicPartitions request
    // | topics(compact_array) | tag_buffer |
    // topic: | topic_name(compact_string)| tag_buffer |
    // 1 read the topics
    // 1.1 read the varint(the length of the topics(compact_array)
    uint32_t req_length_varint = read_unsigned_varint(client_fd);
    std::cout << "req_length_varint: " << req_length_varint << std::endl;
    // 1.2 read each value in the compact_array
    //     here is the value: topic
    //     | topic_name(compact_string) | tag_buffer |
    std::vector<std::string> topic_names;
    for (uint32_t i = 0; i < req_length_varint - 1; i++) { 
        std::string topic_name = read_compact_string(client_fd);
        std::cout << "topic_name: " << topic_name << std::endl;
        topic_names.push_back(topic_name);
        
        // tag_buffer
        uint8_t tag_buffer;
        recv_all(client_fd, &tag_buffer, sizeof(tag_buffer));
    }

    // 1.3 read the tag field
    uint8_t tagfield;
    recv_all(client_fd, &tagfield, 1);
    
    return DescrTopicPartitionReq{topic_names};
}


std::vector<uint8_t> build_api_version_res_body(int16_t error_code) {
    // 3 ApiVersions Response Body
    // error_code | api_keys | throttle_time_ms | TAG_BUFFER
    std::vector<uint8_t> api_versions_response_body;
    // 3.1 error code
    append_big_endian<int16_t>(api_versions_response_body, error_code);
    // 3.2 api keys: api_keys array length
    std::vector<uint8_t> api_keys;
    append_big_endian<uint8_t>(api_keys, (uint8_t)3); // api_keys array length
    append_big_endian<int16_t>(api_keys, (int16_t)(0x12)); // api_key = 18
    append_big_endian<int16_t>(api_keys, (int16_t)0);      // min_version
    append_big_endian<int16_t>(api_keys, (int16_t)4);      // max_version
    append_big_endian<uint8_t>(api_keys, (uint8_t)0);      // tag_buffer

    append_big_endian<int16_t>(api_keys, (int16_t)(75)); // api_key = 75
    append_big_endian<int16_t>(api_keys, (int16_t)0);      // min_version
    append_big_endian<int16_t>(api_keys, (int16_t)4);      // max_version
    append_big_endian<uint8_t>(api_keys, (uint8_t)0);      // tag_buffer
    api_versions_response_body.insert(api_versions_response_body.end(),
                                      api_keys.begin(), api_keys.end());
    // 4 throttle_time_ms
    append_big_endian<int32_t>(api_versions_response_body, (int32_t)0);
    // 5 tag_buffer
    append_big_endian<uint8_t>(api_versions_response_body, (uint8_t)0);

    return api_versions_response_body;
}

RecordBatch::RecordBatch(const std::string& path) {
    file_.open(path, std::ios::binary);
    if (!file_.is_open()) {
        std::cout << "Failed to open file: " << path << std::endl;
    } else {
        std::cout << "Opened file: " << path << std::endl;
    }
    base_offset_ = RecordBatch::read_base_offset();
}

RecordBatch::~RecordBatch() {
    file_.close();
}

int64_t RecordBatch::read_base_offset() {
    std::vector<uint8_t> buffer(8);
    file_.seekg(0, std::ios::beg);
    file_.read(reinterpret_cast<char*>(buffer.data()), buffer.size());
    int64_t ret = read_big_endian<int64_t>(buffer.data());
    return ret;
}

int32_t RecordBatch::read_batch_length() {
    std::array<uint8_t, 4> buffer;
    file_.seekg(8, std::ios::beg);
    file_.read(reinterpret_cast<char*>(buffer.data()), buffer.size());
    auto ret = read_big_endian<int32_t>(buffer.data());
    return ret;
}

int32_t RecordBatch::read_partition_leader_epoch() {
    std::array<uint8_t, 4> buffer;
    file_.seekg(12, std::ios::beg);
    file_.read(reinterpret_cast<char*>(buffer.data()), buffer.size());
    auto ret = read_big_endian<int32_t>(buffer.data());
    return ret;
}

int8_t RecordBatch::read_magic() {
    std::array<uint8_t, 1> buffer;
    file_.seekg(16, std::ios::beg);
    file_.read(reinterpret_cast<char*>(buffer.data()), buffer.size());
    auto ret = read_big_endian<int8_t>(buffer.data());
    return ret;
}

int32_t RecordBatch::read_crc() {
    std::array<uint8_t, 4> buffer;
    file_.seekg(17, std::ios::beg);
    file_.read(reinterpret_cast<char*>(buffer.data()), buffer.size());
    auto ret = read_big_endian<int32_t>(buffer.data());
    return ret;
}

int16_t RecordBatch::read_attributes() {
    std::array<uint8_t, 2> buffer;
    file_.seekg(21, std::ios::beg);
    file_.read(reinterpret_cast<char*>(buffer.data()), buffer.size());
    auto ret = read_big_endian<int16_t>(buffer.data());
    return ret;
}
