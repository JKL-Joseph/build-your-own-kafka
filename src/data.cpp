#include "../include/data.h"
#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>
#include <cstdio>
#include "../include/metadata_manager.h"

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

ssize_t recv_all(int fd, uint8_t *buffer, size_t length) { 
    ssize_t received = 0;
    while (received < length) { 
        ssize_t n = recv(fd, buffer + received, length - received, 0);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            std::cerr << "recv error: " << strerror(errno) << std::endl;
            return n;
        }
        if (n == 0) {
            std::cerr << "connection closed" << std::endl;
            return n;
        }
        received += n;
    }
    return received;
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
    uint32_t len = read_unsigned_varint(client_fd) - 1;
    std::string str(len, '\0');
    std::array<uint8_t, 1> buffer;
    str.resize(len);
    for (uint32_t i = 0; i < len; i++) {
        recv_all(client_fd, buffer.data(), buffer.size());
        str[i] = buffer[0];
    }
    if (!str.empty() && str.back() == '\0') {
        str.pop_back();
    }
    return str;
}

std::optional<std::string> read_compact_nullable_string(int client_fd) {
    uint32_t len = read_unsigned_varint(client_fd);
    if (len == 0) {
        return std::nullopt; // Return an empty optional for null string
    }
    len -= 1; // Adjust length for the null terminator
    std::string str(len, '\0');
    std::array<uint8_t, 1> buffer;
    str.resize(len);
    for (uint32_t i = 0; i < len; i++) {
        recv_all(client_fd, buffer.data(), buffer.size());
        str[i] = buffer[0];
    }
    if (!str.empty() && str.back() == '\0') {
        str.pop_back();
    }
    return str;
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

std::vector<uint8_t> build_describe_topic_partitions_body(const std::vector<std::string>& topic_names, MetadataManager& metadata_manager) {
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
        std::cout << "topic name(req): " << topic_name << std::endl;
        std::vector<uint8_t> topic;
        // error_code
        int16_t error_code = 0;
        if (metadata_manager.is_topic_exist(topic_name)) {
            error_code = 0;
        } else {
            error_code = 3;
        }
        append_big_endian<int16_t>(topic, error_code); 

        // topic_name: compact string
        uint32_t str_len = topic_name.size() + 1;
        std::vector<uint8_t> str_len_buf = uint32_to_unsigned_varint(str_len);
        std::vector<uint8_t> str_buf(topic_name.begin(), topic_name.end());
        topic.insert(topic.end(), str_len_buf.begin(), str_len_buf.end());
        topic.insert(topic.end(), str_buf.begin(), str_buf.end());

        // topic_id
        std::array<uint8_t, 16> uuid = metadata_manager.get_topic_uuid(topic_name);
        topic.insert(topic.end(), uuid.begin(), uuid.end());

        // is_internel
        append_big_endian<uint8_t>(topic, (uint8_t)0);

        // partitions
        // append_big_endian<uint8_t>(topic, (uint8_t)1);
        std::vector<uint8_t> partition_array = build_partition_array(topic_name, metadata_manager);
        topic.insert(topic.end(), partition_array.begin(), partition_array.end());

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

std::vector<uint8_t> build_partition_array(const std::string& topic_name, MetadataManager& metadata_manager) {
    std::vector<uint8_t> partition_array;
    std::vector<uint8_t> partition_array_body;
    auto topic_partitions = metadata_manager.get_topic_partitions(topic_name);
    for (std::shared_ptr<Value>& value : topic_partitions) {
        auto partition_value = std::dynamic_pointer_cast<PartitionRecord>(value);
        if (partition_value == nullptr) {
            std::cout << "partition_value is null" << std::endl;
            continue;
        }
        // 1 error code
        // std::cout << "["<< __FILE__ << ":" << __LINE__ << "]: " <<  << std::endl;
        append_big_endian<int16_t>(partition_array_body, (int16_t)0); 

        // 2 partition index
        append_big_endian<int32_t>(partition_array_body, partition_value->get_partition_id());
        // 3 leader ID
        append_big_endian<int32_t>(partition_array_body, partition_value->get_leader_id());
        // 4 leader epoch
        append_big_endian<int32_t>(partition_array_body, partition_value->get_leader_epoch());
        
        // 5 replica nodes
        std::vector<uint8_t> unsigned_varint_replica_nodes = uint32_to_unsigned_varint(partition_value->get_replica_array_length() + 1);
        std::vector<int32_t> replica_nodes = partition_value->get_replica_array();
        partition_array_body.insert(partition_array_body.end(), unsigned_varint_replica_nodes.begin(), unsigned_varint_replica_nodes.end());
        // partition_array_body.insert(partition_array_body.end(), replica_nodes.begin(), replica_nodes.end());
        for (int32_t val : replica_nodes) {append_big_endian<int32_t>(partition_array_body, val);}
        // 6 isr nodes
        std::vector<uint8_t> unsigned_varint_isr_nodes = uint32_to_unsigned_varint(partition_value->get_isr_array_length() + 1);
        std::vector<int32_t> isr_nodes = partition_value->get_isr_array();
        partition_array_body.insert(partition_array_body.end(), unsigned_varint_isr_nodes.begin(), unsigned_varint_isr_nodes.end());
        // partition_array_body.insert(partition_array_body.end(), isr_nodes.begin(), isr_nodes.end());
        for (int32_t val : isr_nodes) {append_big_endian<int32_t>(partition_array_body, val);}
        // 7 eligible leader replicas
        append_big_endian<uint8_t>(partition_array_body, (uint8_t)1);
        // 8 last known elr
        append_big_endian<uint8_t>(partition_array_body, (uint8_t)1);
        // 9 offline replicas
        append_big_endian<uint8_t>(partition_array_body, (uint8_t)1);
        // 10 tag_bufffer
        append_big_endian<uint8_t>(partition_array_body, (uint8_t)0);
    }
    uint32_t partition_array_varlen = topic_partitions.size() + 1;
    std::vector<uint8_t> partition_array_varlen_bytes = uint32_to_unsigned_varint(partition_array_varlen);
    partition_array.insert(partition_array.end(), partition_array_varlen_bytes.begin(), partition_array_varlen_bytes.end());
    partition_array.insert(partition_array.end(), partition_array_body.begin(), partition_array_body.end());
    return partition_array;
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
    append_big_endian<uint8_t>(api_keys, (uint8_t)5); // api_keys array length

    append_big_endian<int16_t>(api_keys, (int16_t)(1)); // api_key = 1 Fetch
    append_big_endian<int16_t>(api_keys, (int16_t)0);      // min_version
    append_big_endian<int16_t>(api_keys, (int16_t)16);      // max_version
    append_big_endian<uint8_t>(api_keys, (uint8_t)0);      // tag_buffer

    append_big_endian<int16_t>(api_keys, (int16_t)(0x12)); // api_key = 18 APIversions
    append_big_endian<int16_t>(api_keys, (int16_t)0);      // min_version
    append_big_endian<int16_t>(api_keys, (int16_t)4);      // max_version
    append_big_endian<uint8_t>(api_keys, (uint8_t)0);      // tag_buffer

    append_big_endian<int16_t>(api_keys, (int16_t)(75)); // api_key = 75 Partitions
    append_big_endian<int16_t>(api_keys, (int16_t)0);      // min_version
    append_big_endian<int16_t>(api_keys, (int16_t)4);      // max_version
    append_big_endian<uint8_t>(api_keys, (uint8_t)0);      // tag_buffer

    append_big_endian<int16_t>(api_keys, (int16_t)(0)); // api_key = 0 Produce API
    append_big_endian<int16_t>(api_keys, (int16_t)0);      // min_version
    append_big_endian<int16_t>(api_keys, (int16_t)11);      // max_version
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
    // Decoder decoder;
    // auto val = decoder.read_int64(buffer.data());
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

int32_t RecordBatch::read_last_offset_delta() {
    std::array<uint8_t, 4> buffer;
    file_.seekg(23, std::ios::beg);
    file_.read(reinterpret_cast<char*>(buffer.data()), buffer.size());
    auto ret = read_big_endian<int32_t>(buffer.data());
    return ret;
}

int64_t RecordBatch::read_base_timestamp() {
    std::array<uint8_t, 8> buffer;
    file_.seekg(27, std::ios::beg);
    file_.read(reinterpret_cast<char*>(buffer.data()), buffer.size());
    auto ret = read_big_endian<int64_t>(buffer.data());
    return ret;
}

int64_t RecordBatch::read_max_timestamp() { 
    std::array<uint8_t, 8> buffer;
    file_.seekg(35, std::ios::beg);
    file_.read(reinterpret_cast<char*>(buffer.data()), buffer.size());
    auto ret = read_big_endian<int64_t>(buffer.data());
    return ret;
}

int64_t RecordBatch::read_producer_id() { 
    std::array<uint8_t, 8> buffer;
    file_.seekg(43, std::ios::beg);
    file_.read(reinterpret_cast<char*>(buffer.data()), buffer.size());
    auto ret = read_big_endian<int64_t>(buffer.data());
    return ret;
}

int16_t RecordBatch::read_producer_epoch() { 
    std::array<uint8_t, 2> buffer;
    file_.seekg(51, std::ios::beg);
    file_.read(reinterpret_cast<char*>(buffer.data()), buffer.size());
    auto ret = read_big_endian<int16_t>(buffer.data());
    return ret;
}

int32_t RecordBatch::read_base_sequence() { 
    std::array<uint8_t, 4> buffer;
    file_.seekg(53, std::ios::beg);
    file_.read(reinterpret_cast<char*>(buffer.data()), buffer.size());
    auto ret = read_big_endian<int32_t>(buffer.data());
    return ret;
}

int32_t RecordBatch::read_records_length() { 
    std::array<uint8_t, 4> buffer;
    file_.seekg(57, std::ios::beg);
    file_.read(reinterpret_cast<char*>(buffer.data()), buffer.size());
    auto ret = read_big_endian<int32_t>(buffer.data());
    return ret;
}

int32_t RecordBatch::zigzag_decode(uint32_t val) {
    return static_cast<int32_t>((val >> 1) ^ (-(val & 1)));
}

uint32_t RecordBatch::zigzag_encode(int32_t val) {
    return static_cast<uint32_t>((val << 1) ^ (val >> 31));
}

uint32_t RecordBatch::read_unsigned_varint() { 
    uint32_t ret = 0;
    for (int i = 0; i < 5; i++) {
        uint8_t byte;
        file_.read(reinterpret_cast<char*>(&byte), 1);
        ret |= ((byte & 0x7f) << (i * 7));
        if ((byte & 0x80) == 0)
            break;
    }
    return ret;
}

int32_t RecordBatch::record_length() {
    uint32_t length = RecordBatch::read_unsigned_varint();
    return RecordBatch::zigzag_decode(length);
}

int8_t RecordBatch::record_attributes() {
    uint8_t byte;
    file_.read(reinterpret_cast<char*>(&byte), 1);
    return static_cast<int8_t>(byte);
}

int32_t RecordBatch::record_timestamp_delta() {
    uint32_t length = RecordBatch::read_unsigned_varint();
    return RecordBatch::zigzag_decode(length);
}

int32_t RecordBatch::record_offset_delta() {
    uint32_t length = RecordBatch::read_unsigned_varint();
    return RecordBatch::zigzag_decode(length);
}

int32_t RecordBatch::record_key_length() {
    uint32_t length = RecordBatch::read_unsigned_varint();
    return RecordBatch::zigzag_decode(length);
}

int32_t RecordBatch::record_value_length() {
    uint32_t length = RecordBatch::read_unsigned_varint();
    return RecordBatch::zigzag_decode(length);
}

int8_t RecordBatch::record_value_frame_version() {
    uint8_t byte;
    file_.read(reinterpret_cast<char*>(&byte), 1);
    return static_cast<int8_t>(byte);
}

int8_t RecordBatch::record_value_type() {
    uint8_t byte;
    file_.read(reinterpret_cast<char*>(&byte), 1);
    return static_cast<int8_t>(byte);
}

int8_t RecordBatch::record_value_version() {
    uint8_t byte;
    file_.read(reinterpret_cast<char*>(&byte), 1);
    return static_cast<int8_t>(byte);
}

uint32_t RecordBatch::record_value_name_length() {
    record_value_name_length_ = RecordBatch::read_unsigned_varint();
    return record_value_name_length_;
}

std::string RecordBatch::record_value_name() {
    uint32_t length = record_value_name_length_ - 1;
    
    std::string name(length, '\0');
    file_.read(const_cast<char*>(name.data()), length);
    
    if (!name.empty() && name.back() == '\0') {
        name.pop_back();
    }

    return name;
}

int16_t RecordBatch::record_value_feature_level() {
    std::array<uint8_t, 2> buffer;
    
    file_.read(reinterpret_cast<char*>(buffer.data()), buffer.size());
    // printf("\narray0: %0x\n", buffer[0]);
    // printf("array1: %0x\n", buffer[1]);
    return read_big_endian<int16_t>(buffer.data());
}

uint32_t RecordBatch::record_value_tagged_fields_count() {
    return RecordBatch::read_unsigned_varint();
}

// >>>>>>>>>> Decoder Begin >>>>>>>>>>
int64_t Decoder::read_int64() { 
    std::array<uint8_t, 8> buff;
    for (int i = 0; i < 8; i++) {
        buff[i] = Decoder::read_byte();
        // printf("%02X ", buff[i]);
    }
    // printf("\n");
    return read_big_endian<int64_t>(buff.data());
}

int32_t Decoder::read_int32() { 
    std::array<uint8_t, 4> buffer;
    for (int i = 0; i < 4; i++) {
        buffer[i] = Decoder::read_byte();
    }
    return read_big_endian<int32_t>(buffer.data());
}

int16_t Decoder::read_int16() { 
    std::array<uint8_t, 2> buffer;
    for (int i = 0; i < 2; i++) {
        buffer[i] = Decoder::read_byte();
    }
    return read_big_endian<int16_t>(buffer.data());
}

int8_t Decoder::read_int8() { 
    std::array<uint8_t, 1> buffer;
    for (int i = 0; i < 1; i++) {
        buffer[i] = Decoder::read_byte();
    }
    return read_big_endian<int8_t>(buffer.data());
}

int32_t Decoder::zigzag_decode(uint32_t n) {
    return static_cast<int32_t>((n >> 1) ^ (-(n & 1)));
}

uint32_t Decoder::zigzag_encode(int32_t n) {
    return static_cast<uint32_t>((n << 1) ^ (n >> 31));
}

uint8_t Decoder::read_byte() {
    if (pos_ >= buffer_.size()) {
        throw std::runtime_error(
            "Decoder: buffer overron: pos=" +
            std::to_string(pos_) + 
            ", buffer size=" + 
            std::to_string(buffer_.size())
        );
    }
    return buffer_[pos_++];
}

uint32_t Decoder::read_uint32_varint() {
    uint32_t val = 0;
    for (int i = 0; i < 5; i++) { 
        uint8_t byte = read_byte();
        val |= (byte & 0x7f) << (7 * i);
        if ((byte & 0x80) == 0) {
            break;
        }
    }
    return val;
}

int32_t Decoder::read_signed_varint() { 
    uint32_t val = Decoder::read_uint32_varint();
    return Decoder::zigzag_decode(val);
}

std::string Decoder::read_compact_string(uint32_t length) {
    uint32_t len = length - 1;
    std::string str(len, '\0');
    str.resize(len);
    for (uint32_t i = 0; i < len; i++) {
        str[i] = read_byte();
    }
    if (!str.empty() && str.back() == '\0') {
        str.pop_back();
    }
    return str;
}

std::array<uint8_t, 16> Decoder::read_uuid() { 
    std::array<uint8_t, 16> uuid;
    for (size_t i = 0; i < 16; i++) {
        uuid[i] = read_byte();
    }
    return uuid;
}

std::vector<uint8_t> Decoder::read_bytes(uint32_t length) {
    std::vector<uint8_t> bytes(length);
    for (uint32_t i = 0; i < length; i++) {
        bytes[i] = read_byte();
    }
    return bytes;
}
// <<<<<<<<<< Decoder End <<<<<<<<<<

std::vector<uint8_t> read_file(const std::string& path) {
    std::ifstream file(path, std::ios::binary);
    if (!file.is_open()) {
        std::cerr << "Failed to open file: " << path << std::endl;
        return {};
    }
    return {std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>()};
}





// >>>>>>>>>> Value begin >>>>>>>>>>
void Value::print_value() { 
    std::cout << ">>>>>>>>>> Value >>>>>>>>>> "<< std::endl;
    printf("frame version: 0x%02x\n", this->get_frame_version());
    printf("type: 0x%02x\n", this->get_type());
    std::cout << "<<<<<<<<<< Value <<<<<<<<<< "<< std::endl;
}
std::shared_ptr<Value> Value::create_value(int8_t frame_version, int8_t type, Decoder& decoder) { 
    switch (type){
        case 0x0c:
            std::cout << "create FeatureLevelRecord" << std::endl;
            return std::make_shared<FeatureLevelRecord>(frame_version, type, decoder);
        case 0x02:
            std::cout << "create TopicRecord" << std::endl;
            return std::make_shared<TopicRecord>(frame_version, type, decoder);
        case 0x03:
            std::cout << "create PartitionRecord" << std::endl;
            return std::make_shared<PartitionRecord>(frame_version, type, decoder);
        default:
            std::cout << "Unknown type: " << (int)type << std::endl;
            return nullptr;
    }
}
void FeatureLevelRecord::decode(Decoder& decoder) {
    version_ = decoder.read_int8();
    name_length_ = decoder.read_uint32_varint();
    name_ = decoder.read_compact_string(name_length_);
    feature_level_ = decoder.read_int16();
    tagged_fields_count_ = decoder.read_uint32_varint();
}

FeatureLevelRecord::FeatureLevelRecord(int8_t frame_version, int8_t frame_type, Decoder& decoder) {
    this->set_frame_version(frame_version);
    this->set_type(frame_type);
    this->decode(decoder);
}

void FeatureLevelRecord::print_value() { 
    std::cout << ">>>>>> Value [FeatureLevelRecord] >>>>>> "<< std::endl;
    printf("frame version: 0x%02x\n", this->get_frame_version());
    printf("type: 0x%02x\n", this->get_type());
    printf("version: 0x%02x\n", this->version_);
    std::cout << "name length: " << this->name_length_ << std::endl;
    std::cout << "name: " << this->name_ << std::endl;
    std::cout << "feature level: " << this->feature_level_ << std::endl;
    std::cout << "tagged fields cnt: " << this->tagged_fields_count_ << std::endl;
    std::cout << "<<<<<< Value [FeatureLevelRecord] <<<<<< " << std::endl;
};


void TopicRecord::decode(Decoder& decoder) {
    // std::cout << ">>>>>>> decode: Value [TopicRecord] >>>>>>> " << std::endl;
    version_ = decoder.read_int8();
    name_length_ = decoder.read_uint32_varint();
    topic_name_ = decoder.read_compact_string(name_length_);
    topic_uuid_ = decoder.read_uuid();
    tagged_fields_count_ = decoder.read_uint32_varint();
    // std::cout << "<<<<<<< Value [TopicRecord] <<<<<<< " << std::endl;
}

TopicRecord::TopicRecord(int8_t frame_version, int8_t type, Decoder& decoder) {
    this->set_frame_version(frame_version);
    this->set_type(type);
    this->decode(decoder);
}

void TopicRecord::print_value() { 
    std::cout << ">>>>>> Value [TopicRecord] >>>>>> "<< std::endl;
    printf("frame version: 0x%02x\n", this->get_frame_version());
    printf("type: 0x%02x\n", this->get_type());
    printf("version: 0x%02x\n", this->version_);
    std::cout << "name length: " << this->name_length_ << std::endl;
    std::cout << "topic name: " << this->topic_name_ << std::endl;
    std::cout << "topic uuid: ";
    for (int i = 0; i < this->topic_uuid_.size(); i++) {
        printf("%02x", this->topic_uuid_[i]);
    }
    std::cout << std::endl;
    std::cout << "tagged fields cnt: " << this->tagged_fields_count_ << std::endl;
    std::cout << "<<<<<< Value [TopicRecord] <<<<<< " << std::endl;
};

void PartitionRecord::decode(Decoder& decoder) {
    // std::cout << ">>>>>>> Value [PartitionRecord] >>>>>>> " << std::endl;
    version_ = decoder.read_int8();
    partition_id_ = decoder.read_int32();
    topic_uuid_ = decoder.read_uuid();
    
    replica_array_length_ = decoder.read_uint32_varint();
    for (size_t i = 0; i < replica_array_length_ - 1; i++) {
        int32_t element = decoder.read_int32();
        replica_array_.push_back(element);
    }
    
    length_of_in_sync_replica_array_ = decoder.read_uint32_varint();
    for (size_t i = 0; i < length_of_in_sync_replica_array_ - 1; i++) {
        int32_t element = decoder.read_int32();
        in_sync_replica_array_.push_back(element);
    }

    length_of_removing_replica_array_ = decoder.read_uint32_varint();
    length_of_adding_replica_array_ = decoder.read_uint32_varint();

    leader_ = decoder.read_int32();
    leader_epoch_ = decoder.read_int32();
    partition_epoch_ = decoder.read_int32();

    length_of_Directories_array_ = decoder.read_uint32_varint();
    for (size_t i = 0; i < length_of_Directories_array_ - 1; i++) {
        std::array<uint8_t, 16> element = decoder.read_uuid();
        directories_array_.push_back(element);
    }

    tagged_field_cnt_ = decoder.read_uint32_varint();
    // std::cout << "<<<<<<< Value [PartitionRecord] <<<<<<< " << std::endl;
}

PartitionRecord::PartitionRecord(int8_t frame_version, int8_t type, Decoder& decoder) {
    this->set_frame_version(frame_version);
    this->set_type(type);
    this->decode(decoder);
}

void PartitionRecord::print_value() { 
    std::cout << ">>>>>> Value [PartitionRecord] >>>>>> "<< std::endl;
    printf("frame version: 0x%02x\n", this->get_frame_version());
    printf("type: 0x%02x\n", this->get_type());
    printf("version: 0x%02x\n", this->version_);
    std::cout << "topic uuid: ";
    for (int i = 0; i < this->topic_uuid_.size(); i++) {
        printf("%02x", this->topic_uuid_[i]);
    }
    std::cout << "replica_array_length: " << this->replica_array_length_ << std::endl;
    for (size_t i = 0; i < replica_array_.size(); i++) {
        printf("replica_array[%d]: %d\n", i, replica_array_[i]);
    }
 
    std::cout << "length_of_in_sync_replica_array_: " << this->length_of_in_sync_replica_array_ << std::endl;
    for (size_t i = 0; i < in_sync_replica_array_.size(); i++) {
        printf("in_sync_replica_array_[%d]: %d\n", i, in_sync_replica_array_[i]);
    }

    std::cout << "length_of_removing_replica_array: " << length_of_removing_replica_array_ << std::endl;
    std::cout << "length_of_adding_replica_array: " << length_of_adding_replica_array_ << std::endl;
    std::cout << "leader: " << leader_ << std::endl;
    std::cout << "leader_epoch_: " << leader_epoch_ << std::endl;
    std::cout << "partition_epoch_: " << partition_epoch_ << std::endl;

    std::cout << "length_of_Directories_array_: " << length_of_Directories_array_ << std::endl;
    for (int i = 0; i < directories_array_.size(); i++) {
        printf("directories_array_[%d]: ", i);
        for (int j = 0; j < directories_array_[i].size(); j++) {
            printf("%02x", directories_array_[i][j]);
        }
        printf("\n");
    }

    std::cout << "tagged_field_cnt_: " << this->tagged_field_cnt_ << std::endl;
    std::cout << "<<<<<< Value [PartitionRecord] <<<<<< " << std::endl;
}


std::vector<uint8_t> PartitionRecord::get_response_data() {
    std::vector<uint8_t> buffer;
    std::vector<uint8_t> response_data;
    append_big_endian<int8_t>(response_data, this->get_frame_version());
    append_big_endian<int8_t>(response_data, this->get_type());
    append_big_endian<int8_t>(response_data, this->version_);
    append_big_endian<int32_t>(response_data, this->partition_id_);
    response_data.insert(response_data.end(), this->topic_uuid_.begin(), this->topic_uuid_.end());
    
    buffer = uint32_to_unsigned_varint(this->replica_array_length_);
    response_data.insert(response_data.end(), buffer.begin(), buffer.end());
    // append_big_endian<uint32_t>(response_data, this->replica_array_length_);
    for (auto& replica : this->replica_array_) {
        append_big_endian<int32_t>(response_data, replica);
    }
    
    buffer = uint32_to_unsigned_varint(this->length_of_in_sync_replica_array_);
    response_data.insert(response_data.end(), buffer.begin(), buffer.end());
    // append_big_endian<uint32_t>(response_data, this->replica_array_length_);
    for (auto& val : this->in_sync_replica_array_) {
        append_big_endian<int32_t>(response_data, val);
    }

    append_big_endian<uint32_t>(response_data, this->length_of_removing_replica_array_);
    append_big_endian<uint32_t>(response_data, this->length_of_adding_replica_array_);

    append_big_endian<int32_t>(response_data, this->leader_);
    append_big_endian<int32_t>(response_data, this->leader_epoch_);
    append_big_endian<int32_t>(response_data, this->partition_epoch_);

    append_big_endian<uint32_t>(response_data, this->length_of_Directories_array_);
    for (auto& val : this->directories_array_) {
        response_data.insert(response_data.end(), val.begin(), val.end());
    }

    append_big_endian<uint32_t>(response_data, this->tagged_field_cnt_);

    return response_data;
}

RawRecord::RawRecord(int32_t value_length, Decoder& decoder) {
    raw_data_ = decoder.read_bytes(value_length);
}

void RawRecord::print_value() {
    INFO_LOCATION << std::string(raw_data_.begin(), raw_data_.end());
    std::cout << ": ";
    for (auto val : raw_data_) {
        printf("%02x", val);
    }
    std::cout << std::endl;
    return;
}
// <<<<<<<<<< Value End <<<<<<<<<<


// >>>>>>>>>> Record begin >>>>>>>>>>
void Record::decode(Decoder& decoder, LogType log_type) {
    length_ = decoder.read_signed_varint();
    attributes_ = decoder.read_int8();
    timestamp_delta_ = decoder.read_signed_varint();
    offset_delta_ = decoder.read_signed_varint();
    key_length_ = decoder.read_signed_varint();
    std::cout << "key_length_: " << key_length_ << std::endl;
    // TODO: key_ = decoder.read_bytes(key_length_);
    value_length_ = decoder.read_signed_varint();
    if (log_type == LogType::METADATA) {
        int8_t value_frame_version = decoder.read_int8();
        int8_t value_type = decoder.read_int8();
        value_ = Value::create_value(value_frame_version, value_type, decoder);
    } else if (log_type == LogType::TOPIC_RAW_DATA) {
        LOG_LOCATION << "Create Raw Record" << std::endl;
        value_ = std::make_shared<RawRecord>(value_length_, decoder);
    }
    headers_array_count_ = decoder.read_signed_varint();
}


void Record::print_record() {
    // std::cout << ">>>>>>>> Record: >>>>>>>>" << std::endl;
    std::cout << "length: " << length_ << std::endl;
    printf("attributes: 0x%02x\n", attributes_);
    std::cout << "timestamp_delta: " << timestamp_delta_ << std::endl;
    std::cout << "offset delta: " << offset_delta_ << std::endl;
    std::cout << "key length: " << key_length_ << std::endl;
    // TODO: print key
    std::cout << "value length: " << value_length_ << std::endl;
    value_->print_value();
    std::cout << "headers array count: " << headers_array_count_ << std::endl;
    // std::cout << "<<<<<<<< Record: <<<<<<<<" << std::endl;
}

std::vector<uint8_t> Record::get_record_bytes() {
    std::vector<uint8_t> response_data;
    append_big_endian<int32_t>(response_data, length_);
    append_big_endian<int8_t>(response_data, attributes_);
    append_big_endian<int32_t>(response_data, timestamp_delta_);
    append_big_endian<int32_t>(response_data, offset_delta_);
    append_big_endian<int32_t>(response_data, key_length_);
    response_data.insert(response_data.end(), keys_.begin(), keys_.end());
    append_big_endian<int32_t>(response_data, value_length_);
    if (value_) {
        auto value_response = value_->get_value_bytes();
        response_data.insert(response_data.end(), value_response.begin(), value_response.end());
    }
    append_big_endian<int32_t>(response_data, headers_array_count_);
    return response_data;
}
// <<<<<<<<<< Record End <<<<<<<<<<



// >>>>>>>>>> RecordBatchI  >>>>>>>>>>
void RecordBatchI::decode(Decoder& decoder, LogType log_type) {
    base_offset_ = decoder.read_int64();
    batch_length_ = decoder.read_int32();
    partition_leader_epoch_ = decoder.read_int32();
    magic_byte_ = decoder.read_int8();
    crc_ = decoder.read_int32();
    attributes_ = decoder.read_int16();
    last_offset_delta_ = decoder.read_int32();
    base_timestamp_ = decoder.read_int64();
    max_timestamp_ = decoder.read_int64();
    producer_id_ = decoder.read_int64();
    producer_epoch_ = decoder.read_int16();
    base_sequence_ = decoder.read_int32();
    records_length_ = decoder.read_int32();
    for (int i = 0; i < records_length_; i++) {
        auto record = std::make_unique<Record>();
        record->decode(decoder, log_type);
        records_.push_back(std::move(record));
    }
}

void RecordBatchI::print_record_batch() { 
    // std::cout << ">>>>>>>>>>>> RecordBatchI >>>>>>>>>>>>" << std::endl;
    std::cout << "base_offset: " << base_offset_ << std::endl;
    std::cout << "batch_length: " << batch_length_ << std::endl;
    std::cout << "partition_leader_epoch: " << partition_leader_epoch_ << std::endl;
    printf("magic_byte: 0x%02x\n", magic_byte_);
    printf("crc: 0x%08x\n", crc_);
    printf("attributes: 0x%02x\n", attributes_);
    std::cout << "attributes: " << attributes_ << std::endl;
    std::cout << "last_offset_delta: " << last_offset_delta_ << std::endl;
    std::cout << "base_timestamp: " << base_timestamp_ << std::endl;
    std::cout << "max_timestamp: " << max_timestamp_ << std::endl;
    printf("producer_id: 0x%016x\n", static_cast<uint64_t>(producer_id_));
    std::cout << "producer_id: " << producer_id_ << std::endl;
    std::cout << "producer_epoch: " << producer_epoch_ << std::endl;
    std::cout << "base_sequence: " << base_sequence_ << std::endl;
    std::cout << "records_length_: " << records_length_ << std::endl;
    
    for (size_t i = 0; i < records_.size(); i++) {
        printf(">>>>>>>> Record[%ld]: >>>>>>>>\n", i);
        records_[i]->print_record();
        printf("<<<<<<<< Record[%ld]: <<<<<<<<\n", i);
    }

    // std::cout << "<<<<<<<<<<<< RecordBatchI <<<<<<<<<<<<" << std::endl;
}

std::vector<uint8_t> RecordBatchI::get_recordbatchi_bytes() {
    std::vector<uint8_t> response_data;
    append_big_endian<int64_t>(response_data, base_offset_);
    append_big_endian<int32_t>(response_data, batch_length_);
    append_big_endian<int32_t>(response_data, partition_leader_epoch_);
    append_big_endian<int8_t>(response_data, magic_byte_);
    append_big_endian<int32_t>(response_data, crc_);
    append_big_endian<int16_t>(response_data, attributes_);
    append_big_endian<int32_t>(response_data, last_offset_delta_);
    append_big_endian<int64_t>(response_data, base_timestamp_);
    append_big_endian<int64_t>(response_data, max_timestamp_);
    append_big_endian<int64_t>(response_data, producer_id_);
    append_big_endian<int16_t>(response_data, producer_epoch_);
    append_big_endian<int32_t>(response_data, base_sequence_);
    append_big_endian<int32_t>(response_data, records_length_);

    for (auto& record : records_) {
        auto record_response = record->get_record_bytes();
        response_data.insert(response_data.end(), record_response.begin(), record_response.end());
    }

    return response_data;
}
// <<<<<<<<<< RecordBatchI  <<<<<<<<<<

std::vector<std::string> FetchRequest::get_topic_name_by_uuid(const MetadataManager& metadata_manager) {
    std::vector<std::string> topic_name(topics_.size());
    auto topic_name_uid_map = metadata_manager.get_topic_name_to_uuid();
    for (size_t i = 0; i < topics_.size(); i++) {
        topic_name[i] = "null";
        std::array<uint8_t, 16> topic_uuid = topics_[i]->topic_topic_id_;
        std::cout << std::endl;
        for (auto it : topic_name_uid_map) {
            if (it.second == topic_uuid) {
                topic_name[i] = it.first;
            }
        }
    }
    return topic_name;
}
void FetchRequest::parse(int client_fd) {
    std::array<uint8_t, 4> buffer_4B;
    std::array<uint8_t, 1> buffer_1B;
    std::array<uint8_t, 16> buffer_16B;
    std::array<uint8_t, 8> buffer_8B;
    // 1 max_wait_ms_
    recv_all(client_fd, buffer_4B.data(), buffer_4B.size());
    max_wait_ms_ = read_big_endian<int32_t>(buffer_4B.data());
    // 2 min_bytes_
    recv_all(client_fd, buffer_4B.data(), buffer_4B.size());
    min_bytes_ = read_big_endian<int32_t>(buffer_4B.data());
    // 3 max_bytes_
    recv_all(client_fd, buffer_4B.data(), buffer_4B.size());
    max_bytes_ = read_big_endian<int32_t>(buffer_4B.data());
    // 4 isolation_level_
    recv_all(client_fd, buffer_1B.data(), buffer_1B.size());
    isolation_level_ = read_big_endian<int8_t>(buffer_1B.data()); 
    // 5 session_id_
    recv_all(client_fd, buffer_4B.data(), buffer_4B.size());
    session_id_ = read_big_endian<int32_t>(buffer_4B.data());
    // 6 session_epoch
    recv_all(client_fd, buffer_4B.data(), buffer_4B.size());
    session_epoch_ = read_big_endian<int32_t>(buffer_4B.data());
    
    // 7 topics: topic_id [partitions]
    uint32_t topic_num = read_unsigned_varint(client_fd) - 1;
    // 7.1 topic_id
    for (uint32_t i = 0; i < topic_num; i++) {
        auto topic = std::make_shared<topics>();
        recv_all(client_fd, buffer_16B.data(), buffer_16B.size());
        topic->topic_topic_id_ = buffer_16B;
        // 7.2 partitions
        uint32_t partition_num = read_unsigned_varint(client_fd) - 1;
        std::cout << "partition_num: " << partition_num << std::endl;
        for (uint32_t i = 0; i < partition_num; i++) {
            struct partition partition_element;
            // 7.2.1 partition_id
            recv_all(client_fd, buffer_4B.data(), buffer_4B.size());
            partition_element.partition = read_big_endian<int32_t>(buffer_4B.data());
            // 7.2.2 current_leader_eopch
            recv_all(client_fd, buffer_4B.data(), buffer_4B.size());
            partition_element.current_leader_epoch = read_big_endian<int32_t>(buffer_4B.data());
            // 7.2.3 fetch_offset
            recv_all(client_fd, buffer_8B.data(), buffer_8B.size());
            partition_element.fetch_offset = read_big_endian<int64_t>(buffer_8B.data());
            // 7.2.4 last_fetched_epoch
            recv_all(client_fd, buffer_4B.data(), buffer_4B.size());
            partition_element.last_fetched_epoch = read_big_endian<int32_t>(buffer_4B.data());
            // 7.2.5 log_start_offset
            recv_all(client_fd, buffer_8B.data(), buffer_8B.size());
            partition_element.log_start_offset = read_big_endian<int64_t>(buffer_8B.data());
            // 7.2.6 partition_max_bytes
            recv_all(client_fd, buffer_4B.data(), buffer_4B.size());
            partition_element.parition_max_bytes = read_big_endian<int32_t>(buffer_4B.data());

            // tag_field
            recv_all(client_fd, buffer_1B.data(), buffer_1B.size());
            topic->partitions.push_back(partition_element);
        }
        // tag_field
        recv_all(client_fd, buffer_1B.data(), buffer_1B.size());
        topics_.push_back(topic);
    }

    // 8 forgotten_topics_data
    uint32_t forgotten_topics_data_size = read_unsigned_varint(client_fd) - 1;
    for (uint32_t i = 0; i < forgotten_topics_data_size; i++) { 
        auto forgotten_topic = std::make_shared<ForgottenTopics>();
        recv_all(client_fd, buffer_16B.data(), buffer_16B.size());
        forgotten_topic->forgotten_topic_topic_id_ = buffer_16B;
        
        uint32_t partition_size = read_unsigned_varint(client_fd) - 1;
        for (uint32_t j = 0; j < partition_size; j++) { 
            recv_all(client_fd, buffer_4B.data(), buffer_4B.size());
            int32_t partition_id = read_big_endian<int32_t>(buffer_4B.data());
            forgotten_topic->forgotten_topic_partitions_.push_back(partition_id);
            
            // tag_field
            recv_all(client_fd, buffer_1B.data(), buffer_1B.size());
        }
        // tag_field
        recv_all(client_fd, buffer_1B.data(), buffer_1B.size());
        forgotten_topics_.push_back(forgotten_topic);
    }

    // 9 rack_id (compact string)
    rack_id_ = read_compact_string(client_fd);

    //
    
}

void FetchRequest::print() {
    std::cout << "max_wait_ms: " << max_wait_ms_ << std::endl;
    std::cout << "min_bytes: " << min_bytes_ << std::endl;
    std::cout << "max_bytes: " << max_bytes_ << std::endl;
    std::cout << "isolation_level: " << (int)isolation_level_ << std::endl;
    std::cout << "session_id: " << session_id_ << std::endl;
    std::cout << "session_epoch: " << session_epoch_ << std::endl;
    this->print_topics_();
    this->print_forgotten_topics_();
    std::cout << "rack_id: " << rack_id_ << std::endl;

}

void FetchRequest::print_topics_() {
    std::cout << ">>>>>>>>>>>" << std::endl;
    std::cout << "topics_nums: " << topics_.size() << std::endl;
    std::cout << "--------" << std::endl;
    for (size_t i = 0; i < topics_.size(); i++) {
        std::cout << "topic_num: " << i << std::endl;
        std::cout << "topic_uuid: ";
        for (size_t j = 0; j < topics_[i]->topic_topic_id_.size(); j++) {
            printf("%02x", topics_[i]->topic_topic_id_[j]);
            // std::cout << std::hex << static_cast<int>(topics_[i]->topic_topic_id_[j]);
        }
        std::cout << std::endl;
        auto partitions = topics_[i]->partitions;
        for (size_t j = 0; j < partitions.size(); j++) {
            std::cout << "----" << std::endl;
            std::cout << "partition_num: " << j << "/" <<  partitions.size() - 1 << std::endl;
            std::cout << "partition_id: " << partitions[j].partition << std::endl;
            std::cout << "current_leader_epoch: " << partitions[j].current_leader_epoch << std::endl;
            std::cout << "fetch_offset: " << partitions[j].fetch_offset << std::endl;
            std::cout << "last_fetched_epoch: " << partitions[j].last_fetched_epoch << std::endl;
            std::cout << "log_start_offset: " << partitions[j].log_start_offset << std::endl;
            std::cout << "parition_max_bytes: " << partitions[j].parition_max_bytes << std::endl;
        }
    }
    std::cout << "--------" << std::endl;
    std::cout << "<<<<<<<<<<" << std::endl;
}

void FetchRequest::print_forgotten_topics_() {
    std::cout << ">>>>>>>>>>>" << std::endl;
    std::cout << "forgotten_topics_nums: "<< forgotten_topics_.size() << std::endl;
    std::cout << "--------" << std::endl;
    for (size_t i = 0; i < forgotten_topics_.size(); i++) {
        std::cout << "forgotten_topics_num: " << i << "/" << forgotten_topics_.size()-1 << std::endl;
        std::cout << "forgotten_topics_uuid: ";
        for (size_t j = 0; j < forgotten_topics_[i]->forgotten_topic_topic_id_.size(); j++) {
            printf("%02x", forgotten_topics_[i]->forgotten_topic_topic_id_[j]);
        }
        std::cout << std::endl;
        auto partitions = forgotten_topics_[i]->forgotten_topic_partitions_;
        for (size_t j = 0; j < partitions.size(); j++) {
            std::cout << "----" << std::endl;
            std::cout << "partition_id: ";
            std::cout << partitions[j] << " " << std::endl;
        }
        std::cout << std::endl;
    }
    std::cout << "--------" << std::endl;
    std::cout << "<<<<<<<<<<" << std::endl;
}

std::vector<uint8_t> FetchRequest::build_fetch_response_body(const MetadataManager& metadata_manager) { 
    // | throttle_time_ms | error_code | response_field | 
    std::vector<uint8_t> fetch_response_body;
    
    // 1 throttle_time_ms
    append_big_endian<int32_t>(fetch_response_body, (int32_t)0);
    
    // 2 error_code
    append_big_endian<int16_t>(fetch_response_body, (int16_t)0);
    
    // 3 session_ID
    append_big_endian<int32_t>(fetch_response_body, session_id_);

    // 4 responses for each topic
    // responses: topic_id [partitions]
    // 4.1 response length
    std::vector<uint8_t> length = uint32_to_unsigned_varint((uint32_t)(topics_.size() + 1));
    fetch_response_body.insert(fetch_response_body.end(), length.begin(), length.end());
    // 4.2 response body
    for (auto topic : topics_) { 
        // 4.2.1 topic_id
        std::array<uint8_t, 16> topic_uuid = topic->topic_topic_id_;
        
        // 4.2.2 partitions
        auto partitions = topic->partitions;
        std::vector<uint8_t> partitions_response = FetchRequest::fetch_request_body_partitions(metadata_manager, topic);

        fetch_response_body.insert(fetch_response_body.end(), topic_uuid.begin(), topic_uuid.end());
        fetch_response_body.insert(fetch_response_body.end(), partitions_response.begin(), partitions_response.end());
        // Topic Response TAG_BUFFER
        append_big_endian<uint8_t>(fetch_response_body, 0);
    }
    // 5 tag_buffer
    append_big_endian<uint8_t>(fetch_response_body, (uint8_t)0);
    return fetch_response_body;
}

std::vector<uint8_t> FetchRequest::fetch_request_body_partitions(const MetadataManager& metadata_manager, const std::shared_ptr<topics>& topic) {
    std::vector<uint8_t> partitions_response;
    auto partitions = topic->partitions;
    auto topic_uuid = topic->topic_topic_id_;

    // find this topic and its' partitions
    int16_t error_code = 0;
    std::vector<std::shared_ptr<Value>> topic_value_meta = metadata_manager.get_topic_partitions(topic_uuid);
    if (topic_value_meta.empty()) {
        std::cout << "[" << __FILE__ << ":" << __LINE__ << "][ERROR]: ";
        std::cout << "Topic_Value is empty, Topic not exists" << std::endl;
        error_code = 100;
    } else { 
        error_code = 0;
    }

    // 4.2.2.1 partition length
    std::vector<uint8_t> partition_length = uint32_to_unsigned_varint(uint32_t(partitions.size() + 1));
    partitions_response.insert(partitions_response.end(), partition_length.begin(), partition_length.end());
    // 4.2.2.2 partition body
    for (auto partition : partitions) { 
        std::vector<uint8_t> partition_response_body;
        // 4.2.2.2.1 partition id
        int32_t partition_id = partition.partition;

        append_big_endian<int32_t>(partition_response_body, partition_id);
        // 4.2.2.2.2 error_code
        std::shared_ptr<PartitionRecord> partition_value_meta;
        if (error_code == 0) {
            for (auto &value : topic_value_meta) { 
                // std::cout << "topic_value_type: " << std::hex << value->get_type();
                printf(" topic_value_type: %02x\n", value->get_type());
                if (value->get_type() == 0x03) {
                    if (std::dynamic_pointer_cast<PartitionRecord>(value)->get_partition_id() == partition_id) {
                        std::cout << "[" << __FILE__ << ":" << __LINE__ << "][INFO]: ";
                        std::cout << "Find partition value!" << std::endl;
                        partition_value_meta = std::dynamic_pointer_cast<PartitionRecord>(value);
                        break;
                    }
                }
            }   
        }

        append_big_endian<int16_t>(partition_response_body, error_code);
        
        // 4.2.2.2.3 high watermark
        append_big_endian<int64_t>(partition_response_body, 0);
        // 4.2.2.2.4 last_stable_offset
        append_big_endian<int64_t>(partition_response_body, 0);
        // 4.2.2.2.5 log_start_offset
        append_big_endian<int64_t>(partition_response_body, 0);
        // 4.2.2.2.6 aborted_transactions
        // | length | producer_id  first_offset |
        std::vector<uint8_t> aborted_transactions_count = uint32_to_unsigned_varint((uint32_t)1);
        partition_response_body.insert(partition_response_body.end(), aborted_transactions_count.begin(), aborted_transactions_count.end());
        // 4.2.2.2.7 prefered_read_replicia
        append_big_endian<int32_t>(partition_response_body, 0);            
        
        // 4.2.2.2.8 records (compact_string)
        // std::vector<uint8_t> record_body = partition_value_meta->get_response_data();
        std::cout << "[" << __FILE__ << ":" << __LINE__ << "][INFO]: ";
        std::cout << "record_batch_list_raw_ size: " << record_batch_list_raw_.size() << std::endl;
        std::vector<uint8_t> record_body;
        std::vector<uint8_t> records_length;
        if (record_batch_list_raw_.empty()) {
            record_body = {};
            records_length = uint32_to_unsigned_varint((uint32_t)1);
        } else {
            for (auto& val : record_batch_list_raw_) {
                record_body.insert(record_body.end(), val.begin(), val.end());
            }
            records_length = uint32_to_unsigned_varint((uint32_t)record_body.size()+1);
        }
        partition_response_body.insert(partition_response_body.end(), records_length.begin(), records_length.end());
        partition_response_body.insert(partition_response_body.end(), record_body.begin(), record_body.end());
        // partition_response_body.insert(partition_response_body.end(), record_body.begin(), record_body.end());
        // 4.2.2.2.9 diverging_epoch<tag: 0>
        append_big_endian<uint8_t>(partition_response_body, 0);
        // std::vector<uint8_t> diverging_epoch_count = uint32_to_unsigned_varint((uint32_t)1);
        // partition_response_body.insert(partition_response_body.end(), diverging_epoch_count.begin(), diverging_epoch_count.end());
        
        partitions_response.insert(partitions_response.end(), partition_response_body.begin(), partition_response_body.end());
    }
    return partitions_response;
}

void FetchRequest::fill_recordbatch_from_partition_log(const std::string& path) {
    std::cout << "[" << __FILE__ << ":" << __LINE__ << "][INFO]: ";
    std::cout << "Fill record batch from partition log: " << path << std::endl;
    Decoder decoder(read_file(path));
    while (decoder.pos() < decoder.size()) {
        auto record_batch = std::make_shared<RecordBatchI>();
        size_t start_pos = decoder.pos();
        record_batch->decode(decoder, LogType::TOPIC_RAW_DATA);
        size_t end_pos = decoder.pos();
        size_t record_batch_size = end_pos - start_pos;
        std::vector<uint8_t> record_batch_bytes = decoder.get_raw_bytes(start_pos, record_batch_size);
        std::cout << "record_batch_size: " << record_batch_size << std::endl;
        std::cout << "record_batch_list_raw_ size: " << record_batch_list_raw_.size() << std::endl;
        record_batch_list_raw_.push_back(record_batch_bytes);
        std::cout << "[after insert]: record_batch_list_raw_ size: " << record_batch_list_raw_.size() << std::endl;
        printf(">>>>>>>>>>>>>>>>>>>>> FETCH REQUEST PARTITION >>>>>>>>>>>>>>>>>>>>>>>\n");
        record_batch->print_record_batch();
        printf("<<<<<<<<<<<<<<<<<<<<<\n");
        record_batch_list_.push_back(record_batch);
    }
}
void ConfigFile::fill_log_root_path() {
    std::ifstream file(config_path_);
    if (!file.is_open()) {
        std::cerr << "Failed to open config file: " << config_path_ << std::endl;
    }

    std::string line;
    while (std::getline(file, line)) {
        auto it = line.find("=");
        std::string key = line.substr(0, it);
        std::string value = line.substr(it + 1);
        if (key == "log.dirs") {
            log_root_path_ = value;
            // std::cout << "find log.dirs: " << value << std::endl;
        }
    }
}

void ConfigFile::print_config() {
    std::cout << "Config file: " << config_path_ << std::endl;
    std::ifstream file(config_path_);
    if (!file.is_open()) {
        std::cerr << "Failed to open config file: " << config_path_ << std::endl;
        return;
    }

    std::string line;
    while (std::getline(file, line)) {
        std::cout << "[CONFIG] " << line << std::endl;
    }
    return;
}

void ConfigFile::print_log_file() {
    for (auto& log_path : log_files_path_) {
        std::cout << "[LOG FILE PATH]: " << log_path << std::endl;
    }
    return;
}

void ConfigFile::collect_log_files() {
    std::string root_path = log_root_path_;
    if (!std::filesystem::exists(root_path) || !std::filesystem::is_directory(root_path)) {
        std::cout << "[ERROR] Log root path does not exist or is not a directory" << std::endl;
        return;
    }

    for (const auto& entry : std::filesystem::recursive_directory_iterator(root_path)) {
        if (entry.is_regular_file()) {
            log_files_path_.push_back(entry.path());
        }
    }
    std::cout << "[INFO] Found " << log_files_path_.size() << " log files" << std::endl;
}

std::string ConfigFile::get_log_partition_metadata_path(const std::string& str) {
    for (auto& path : log_files_path_) {
        if (path.find(str) != std::string::npos && path.find("partition.metadata") != std::string::npos) {
            return path;
        }
    }
    return "null";
}

std::string ConfigFile::get_log_partition_path(const std::string& str) {
    for (auto& path : log_files_path_) {
        if (path.find(str) != std::string::npos && path.find(".log") != std::string::npos) {
            return path;
        }
    }
    return "null";
}

void ConfigFile::read_topic_partition(const std::string& path) {
    std::cout << "[PATH]: " << path << std::endl;
    std::string line;
    std::ifstream file(path);
    while (std::getline(file, line)) {
        std::cout << line << std::endl;
    }
}