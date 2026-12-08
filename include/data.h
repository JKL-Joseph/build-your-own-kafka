#ifndef DATA_H
#define DATA_H
#include <algorithm>
#include <memory>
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
#include <optional>
#define LOG_LOCATION std::cout << "[LOG] " << "[" << __FILE__ << ":" << __LINE__  << "] "
#define INFO_LOCATION std::cout << "[INFO] " << "[" << __FILE__ << ":" << __LINE__  << "] "
class MetadataManager;
class FetchRequest;
struct DescrTopicPartitionReq {
    std::vector<std::string> topic_names;
};

typedef enum class LogType {
    METADATA = 0,
    TOPIC_RAW_DATA = 1,
    Unknown
} LogType;


// struct Record {
//     std::string key;
//     std::string value;
// };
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
    int32_t read_last_offset_delta();
    int64_t read_base_timestamp();
    int64_t read_max_timestamp();
    int64_t read_producer_id();
    int16_t read_producer_epoch();
    int32_t read_base_sequence();
    int32_t read_records_length();

public:
    // One Record
    int32_t record_length();
    int8_t record_attributes();
    int32_t record_timestamp_delta();
    int32_t record_offset_delta();
    int32_t record_key_length();
    std::vector<uint8_t> record_key(); //TODO
    int32_t record_value_length();
    
    // value
    int8_t record_value_frame_version();
    int8_t record_value_type();
    int8_t record_value_version();
    uint32_t record_value_name_length();
    std::string record_value_name();
    int16_t record_value_feature_level();
    uint32_t record_value_tagged_fields_count();

    // 
public:
    int32_t zigzag_decode(uint32_t val);
    uint32_t zigzag_encode(int32_t val);
    uint32_t read_unsigned_varint();

private:
    int64_t base_offset_;
    std::ifstream file_;
    // std::vector<Record> records_;

private:
    uint32_t record_value_name_length_;
};

void append_int16(std::vector<uint8_t>& data, int16_t value);
void append_uint32(std::vector<uint8_t>& data, uint32_t value);
bool send_all(int sockfd, const uint8_t* data, size_t length);
ssize_t recv_all(int sockfd, uint8_t* data, size_t length);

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
std::optional<std::string> read_compact_nullable_string(int client_fd);

// Request: api version 
std::vector<uint8_t> build_api_version_res_body(int16_t error_code);

// Request: Describe Topic Partitions
std::vector<uint8_t> build_describe_topic_partitions_body(const std::vector<std::string>& topic, MetadataManager& metadata_manager);
std::vector<uint8_t> build_partition_array(const std::string& topic_name, MetadataManager& metadata_manager);
struct DescrTopicPartitionReq  parse_describe_topic_partitions_req(int client_fd); 

// Request: Fetch


template <typename T>
T read_big_endian(const uint8_t* buff) {
    int cnts = sizeof(T);
    T val = 0;
    for (int i = 0; i < cnts; i++) {
        val |= (static_cast<T>(buff[i]) << (8 * (cnts - i - 1)));
    }
    return val;
}


std::vector<uint8_t> read_file(const std::string& path);
class Decoder {
public:
    explicit Decoder(const std::vector<uint8_t>& buffer)
        : buffer_(buffer), pos_(0) 
    {}
    int64_t read_int64();
    int32_t read_int32();
    int16_t read_int16();
    int8_t read_int8();
    int32_t read_signed_varint();
    uint32_t read_uint32_varint();
    int32_t zigzag_decode(uint32_t val);
    uint32_t zigzag_encode(int32_t val);
    std::string read_compact_string(uint32_t length);
    std::array<uint8_t, 16> read_uuid();
    std::vector<uint8_t> read_bytes(uint32_t length);
    std::vector<uint8_t> get_raw_bytes(size_t start_pos, size_t length) { return std::vector<uint8_t>(buffer_.begin() + start_pos, buffer_.begin() + start_pos + length); };
public:
    size_t size() { return buffer_.size(); }
    size_t pos() { return pos_; }
private:
    uint8_t read_byte();
    std::vector<uint8_t> buffer_;
    size_t pos_ = 0;

};

class Value {
public:
    Value() {};
    Value(int8_t frame_version, int8_t frame_type)
        : frame_version_(frame_version), type_(frame_type) {};
    virtual ~Value() = default;
    virtual void decode(Decoder& decoder) = 0;

    int8_t get_frame_version() { return frame_version_;}
    int8_t get_type() { return type_; }
    
    void set_frame_version(int8_t frame_version) { frame_version_ = frame_version; }
    void set_type(int8_t type) { type_ = type; }

    virtual void print_value() = 0;
    virtual std::vector<uint8_t> get_value_bytes() = 0;
    static std::shared_ptr<Value> create_value(int8_t frame_version, int8_t type, Decoder& decoder);
private:
    int8_t frame_version_;
    int8_t type_;
};

class FeatureLevelRecord : public Value {
public:
    FeatureLevelRecord(int8_t frame_version, int8_t frame_type, Decoder& decoder);
    ~FeatureLevelRecord() override = default;

    void decode(Decoder& decoder) override;
    void print_value() override;
    std::vector<uint8_t> get_value_bytes() override {return {};};
private: // type = 0x0c
    int8_t version_;
    uint32_t name_length_;
    std::string name_;
    int16_t feature_level_;
    uint32_t tagged_fields_count_; // unsigned varint
};

class TopicRecord : public Value {
public:
    TopicRecord(int8_t frame_version, int8_t frame_type, Decoder& decoder);    
    ~TopicRecord() override = default;

    void decode(Decoder& decoder) override;
    void print_value() override;
    std::vector<uint8_t> get_value_bytes() override {return {};};
    std::string get_topic_name() {return topic_name_;};
    std::array<uint8_t, 16> get_topic_uuid() {return topic_uuid_;};
private: // type = 0x02
    int8_t version_;
    uint32_t name_length_;
    std::string topic_name_;
    std::array<uint8_t, 16> topic_uuid_;
    uint32_t tagged_fields_count_; 
};

class PartitionRecord : public Value {
public:
    PartitionRecord(int8_t frame_version, int8_t frame_type, Decoder& decoder);    
    ~PartitionRecord() override = default;

    void decode(Decoder& decoder) override;
    void print_value() override;
    std::vector<uint8_t> get_value_bytes() override {return {};};
    std::array<uint8_t, 16> get_topic_uuid() {return topic_uuid_;};
    int32_t get_partition_id() {return partition_id_;};
    int32_t get_leader_id() {return leader_;};
    int32_t get_leader_epoch() {return leader_epoch_;};
    
    uint32_t get_replica_array_length() {return replica_array_length_;};
    std::vector<int32_t> get_replica_array() {return replica_array_;};

    uint32_t get_isr_array_length() {return length_of_in_sync_replica_array_;};
    std::vector<int32_t> get_isr_array() {return in_sync_replica_array_;};

    std::vector<uint8_t> get_response_data();
private: // type = 0x03
    int8_t version_;
    int32_t partition_id_;
    std::array<uint8_t, 16> topic_uuid_;
    
    uint32_t replica_array_length_; // the number of replicas in the replica array.
    std::vector<int32_t> replica_array_;

    uint32_t length_of_in_sync_replica_array_; // unsigned varint
    std::vector<int32_t> in_sync_replica_array_;

    uint32_t length_of_removing_replica_array_; // an unsigned variable size integer indicating the number of replicas in the Removing Replicas array.
    uint32_t length_of_adding_replica_array_; // an unsigned variable size integer indicating the number of replicas in the Adding Replicas array.

    int32_t leader_;
    int32_t leader_epoch_;
    int32_t partition_epoch_;

    uint32_t length_of_Directories_array_; // an unsigned variable size integer indicating the number of directories in the Directories array.
    std::vector<std::array<uint8_t, 16>> directories_array_;

    uint32_t tagged_field_cnt_; // unsigned varint 
};

class RawRecord : public Value {
public:
    RawRecord(int32_t value_length, Decoder& decoder);
    ~RawRecord() override = default;

    void decode(Decoder& decoder) override {};
    void print_value() override;
    std::vector<uint8_t> get_value_bytes() override {return raw_data_;};
    std::vector<uint8_t> get_raw_data() {return raw_data_;};
private:
    std::vector<uint8_t> raw_data_;
};

class  Record {
public: 
    Record() {};
    ~Record() = default;
    void decode(Decoder& decoder, LogType);
    void print_record();
    const std::shared_ptr<Value>& get_value() const { return value_;};
    std::vector<uint8_t> get_record_bytes();
private:
    int32_t length_;
    int8_t attributes_;
    int32_t timestamp_delta_;
    int32_t offset_delta_;
    int32_t key_length_;
    std::vector<uint8_t> keys_;
    int32_t value_length_;
    std::shared_ptr<Value> value_;
    int32_t headers_array_count_; // signed varint
};


class RecordBatchI {
public:
    RecordBatchI() = default;
    ~RecordBatchI() = default;

    // copy
    RecordBatchI(const RecordBatchI&) = default;
    RecordBatchI& operator=(const RecordBatchI&) = default;

    // move
    RecordBatchI(RecordBatchI&&) noexcept = default;
    RecordBatchI& operator=(RecordBatchI&&) noexcept = default;
    
    int64_t get_base_offset() const { return base_offset_; }
    int32_t get_batch_length() const { return batch_length_; }
    
    void decode(Decoder& decoder, LogType log_type);
    void print_record_batch();
    const std::vector<std::shared_ptr<Record>>& get_records() const {return records_;};
    std::vector<uint8_t> get_recordbatchi_bytes();
private:
    int64_t base_offset_;
    int32_t batch_length_;
    int32_t partition_leader_epoch_;
    int8_t magic_byte_;
    int32_t crc_;
    int16_t attributes_;
    int32_t last_offset_delta_;
    int64_t base_timestamp_;
    int64_t max_timestamp_;
    int64_t producer_id_;
    int16_t producer_epoch_;
    int32_t base_sequence_;
    int32_t records_length_; // number of records in this batch
    std::vector<std::shared_ptr<Record>> records_;
};


class FetchRequest {
public:
    FetchRequest() = default;
    ~FetchRequest() = default;

    void parse(int client_fd);
    void print();
    void print_topics_();
    void print_forgotten_topics_();
    size_t get_topics_size() { return topics_.size(); }
private:
struct partition {
        int32_t partition;
        int32_t current_leader_epoch;
        int64_t fetch_offset;
        int32_t last_fetched_epoch;
        int64_t log_start_offset;
        int32_t parition_max_bytes;
    };

    struct replica_state {
        int32_t replica_id;
        int64_t replica_epoch;
    };

    struct topics {
        std::array<uint8_t, 16> topic_topic_id_; // uuid
        std::vector<partition> partitions;
    };

    struct ForgottenTopics {
        std::array<uint8_t, 16> forgotten_topic_topic_id_;
        std::vector<int32_t> forgotten_topic_partitions_;
    };
public:
    std::vector<uint8_t> build_fetch_response_body(const MetadataManager&);
    std::vector<uint8_t> fetch_request_body_partitions(const MetadataManager&, const std::shared_ptr<topics>& topic);
    std::vector<std::string> get_topic_name_by_uuid(const MetadataManager&);
    void fill_recordbatch_from_partition_log(const std::string& path);
    std::vector<uint8_t> get_recordbatchi_bytes() {
        std::vector<uint8_t> recordbatchi_bytes;
        for (auto& record_batch : record_batch_list_) {
            auto recordbatchi_bytes_temp = record_batch->get_recordbatchi_bytes();
            recordbatchi_bytes.insert(recordbatchi_bytes.end(), recordbatchi_bytes_temp.begin(), recordbatchi_bytes_temp.end());
        }
        return recordbatchi_bytes;
    };

    std::vector<std::vector<uint8_t>> get_recordbatchi_raw_bytes() { return record_batch_list_raw_;};
private:
    int32_t max_wait_ms_;
    int32_t min_bytes_;
    int32_t max_bytes_;
    int8_t isolation_level_;
    int32_t session_id_;
    int32_t session_epoch_;

    // topics: topic_id [partitions]
    std::vector<std::shared_ptr<topics>> topics_;

    // forgotten_topics_data: topic_id [partitions]
    std::vector<std::shared_ptr<ForgottenTopics>> forgotten_topics_;
    
    std::string rack_id_; // compact_string
    
    // cluster_id<tag: 0>
    std::string cluster_id_; // compact_nullable_string

    // replica_state<tag: 1>: replica_id replica_epoch
    replica_state replicas_state_;

    std::vector<std::shared_ptr<RecordBatchI>> record_batch_list_;
    std::vector<std::vector<uint8_t>> record_batch_list_raw_;
};

class ConfigFile {
public:
    ConfigFile() = default;
    ~ConfigFile() = default;

    static ConfigFile& get_instance() { static ConfigFile config; return config; }
    void fill_config_path(std::string config_path) {config_path_ = config_path;};
    void fill_log_root_path();
    void print_config();
    void print_log_file();
    void collect_log_files();
    
    std::string get_log_root_path() {return log_root_path_;};
    std::string get_log_partition_metadata_path(const std::string&);
    std::string get_log_partition_path(const std::string& str);
    void read_topic_partition(const std::string& path);
private:
    std::string cluster_metadata_log;
    std::string cluster_metadata_partition;
    std::string config_path_;
    std::string log_root_path_;
    std::vector<std::string> log_files_path_;
};

#endif