#ifndef PRODUCE_API_H
#define PRODUCE_API_H
#include "data.h"
#include "metadata_manager.h"

namespace Produce {
class RecordBatchProduce {
public:
    RecordBatchProduce() = default;
    ~RecordBatchProduce() = default;

    // copy
    RecordBatchProduce(const RecordBatchProduce&) = default;
    RecordBatchProduce& operator=(const RecordBatchProduce&) = default;

    // move
    RecordBatchProduce(RecordBatchProduce&&) noexcept = default;
    RecordBatchProduce& operator=(RecordBatchProduce&&) noexcept = default;
    
    int64_t get_base_offset() const { return base_offset_; }
    int32_t get_batch_length() const { return batch_length_; }
    
    void decode(Decoder& decoder, LogType log_type);
    void print_record_batch();
    const std::vector<Record>& get_records() const { return records_; };
    std::vector<uint8_t> get_recordbatchi_bytes();
private:
    int64_t base_offset_;
    int32_t batch_length_;
    int32_t partition_leader_epoch_;
    int8_t magic_byte_;
    int32_t crc_;
    int16_t attributes_;
    int32_t last_offset_delta_;
    int64_t first_timestamp_;
    int64_t last_timestamp_;
    int64_t producer_id_;
    int16_t producer_epoch_;
    int32_t base_sequence_;
    int32_t records_length_; // number of records in this batch
    std::vector<Record> records_;
};

class Partition {
public:
    Partition() = default;
    ~Partition() = default;
    void parse_record_batches_raw_data();
    std::vector<uint8_t> build_partition_response_body(const std::string& topic_name) const;
public:
    // 1 partition_id
    // 2 record_batches_array_
    // 3 tag_buffer_

    int32_t partition_id_;

    std::vector<uint8_t> record_batches_array_raw_data_;
    std::vector<RecordBatchProduce> record_batches_array_;
    
    uint8_t tag_buffer_;
};

struct Topic {
    std::string topic_name_;
    std::vector<Partition> partitions_array_;
    uint8_t tag_buffer_;
};

struct TopicsArray {
    uint32_t topics_array_length_;
    std::vector<Topic> topics_;
};


struct ProduceRequestBody {
    std::optional<std::string> transactional_id_;
    int16_t required_acks_;
    int32_t timeout_ms_;
    TopicsArray topics_array_;
    uint8_t tag_buffer_;
};


class ProduceApi {
public:
    ProduceApi() = default;
    ~ProduceApi() = default;

    void parse_produce_request(int client_fd, int32_t message_size);
    std::vector<uint8_t> build_produce_response_body();
    std::vector<uint8_t> write_record_batches();
    int write_partition_to_disk(const std::string&, const std::vector<uint8_t>&);
private:    
    std::vector<std::shared_ptr<ProduceRequestBody>> produce_request_body_;
};

};
#endif