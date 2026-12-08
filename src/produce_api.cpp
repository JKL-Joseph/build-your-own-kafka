#include "../include/produce_api.h"
using namespace Produce;

void ProduceApi::parse_produce_request(int client_fd, int32_t message_size) {
    LOG_LOCATION << "Parsing Produce request" << std::endl;
    int32_t bytes_parsed = 0;
    std::array<uint8_t, 2> buffer_2B;
    std::array<uint8_t, 4> buffer_4B;

    auto request_body = std::make_shared<ProduceRequestBody>();
    // 1 transactional_id
    LOG_LOCATION << "Parsing transactional_id" << std::endl;
    request_body->transactional_id_ = read_compact_nullable_string(client_fd);
    if (request_body->transactional_id_.has_value()) {
        bytes_parsed += uint32_to_unsigned_varint(request_body->transactional_id_.value().size() + 1).size() + request_body->transactional_id_.value().size();
        LOG_LOCATION << "transactional_id: " << request_body->transactional_id_.value() << std::endl;
    } else {
        bytes_parsed += uint32_to_unsigned_varint(0).size();
        LOG_LOCATION << "transactional_id: null" << std::endl;
    }
    
    // 2 required_acks
    recv_all(client_fd, buffer_2B.data(), buffer_2B.size());
    request_body->required_acks_ = read_big_endian<int16_t>(buffer_2B.data());
    bytes_parsed += buffer_2B.size();
    // 3 timeout_ms
    recv_all(client_fd, buffer_4B.data(), buffer_4B.size());
    request_body->timeout_ms_ = read_big_endian<int32_t>(buffer_4B.data());
    bytes_parsed += buffer_4B.size();

    // 4 topics_array
    TopicsArray topics_array;
    // 4.1 topics_array_length
    uint32_t topics_array_length = read_unsigned_varint(client_fd) - 1;
    bytes_parsed += uint32_to_unsigned_varint(topics_array_length + 1).size();
    topics_array.topics_array_length_ = topics_array_length;
    // 4.2 topics
    LOG_LOCATION << "topics_array_length: " << topics_array_length << std::endl;
    for (uint32_t i = 0; i < topics_array_length; i++) {
        Topic topic;
        // 4.2.1 topic_name
        topic.topic_name_ = read_compact_string(client_fd);
        bytes_parsed += uint32_to_unsigned_varint(topic.topic_name_.size() + 1).size() + topic.topic_name_.size();
        LOG_LOCATION << "topic_name: " << topic.topic_name_ << std::endl;
        
        // 4.2.2 partitions_array
        std::vector<Partition> partitions_array;
        // 4.2.2.1 partitions_array_length
        uint32_t partitions_array_length = read_unsigned_varint(client_fd) - 1;
        bytes_parsed += uint32_to_unsigned_varint(partitions_array_length + 1).size();
        // 4.2.2.2 partitions
        for (uint32_t j = 0; j < partitions_array_length; j++) {
            Partition partition;
            // 4.2.2.2.1 partition_id
            recv_all(client_fd, buffer_4B.data(), buffer_4B.size());
            partition.partition_id_ = read_big_endian<int32_t>(buffer_4B.data());
            LOG_LOCATION << "Paritition_ID: " << partition.partition_id_ << std::endl;
            bytes_parsed += buffer_4B.size();

            // 4.2.2.2.2 record_batches_array
            uint32_t record_batches_array_length = read_unsigned_varint(client_fd) - 1;
            bytes_parsed += uint32_to_unsigned_varint(record_batches_array_length + 1).size();
            partition.record_batches_array_raw_data_.resize(record_batches_array_length);
            recv_all(client_fd, partition.record_batches_array_raw_data_.data(), record_batches_array_length);
            partition.parse_record_batches_raw_data();
            LOG_LOCATION << "record_batches_array_.size: " << partition.record_batches_array_.size() << std::endl;
            bytes_parsed += record_batches_array_length;
            // 4.2.2.2.3 tag_buffer
            uint8_t tag_buffer;
            recv_all(client_fd, &tag_buffer, sizeof(tag_buffer));
            bytes_parsed += sizeof(tag_buffer);
            partition.tag_buffer_ = tag_buffer;

            partitions_array.push_back(partition);
        }
        topic.partitions_array_ = partitions_array;

        // 4.2.3 tag_buffer
        uint8_t tag_buffer;
        recv_all(client_fd, &tag_buffer, sizeof(tag_buffer));
        bytes_parsed += sizeof(tag_buffer);
        topic.tag_buffer_ = tag_buffer;

        topics_array.topics_.push_back(topic);
    }
    request_body->topics_array_ = topics_array;

    // 5 tag_buffer
    uint8_t tag_buffer;
    recv_all(client_fd, &tag_buffer, sizeof(tag_buffer));
    bytes_parsed += sizeof(tag_buffer);
    request_body->tag_buffer_ = tag_buffer;

    LOG_LOCATION << "Parsed Produce request, bytes_parsed: " << bytes_parsed << "/" << message_size << std::endl;
    produce_request_body_.push_back(request_body);
}

std::vector<uint8_t> ProduceApi::build_produce_response_body() {
    std::vector<uint8_t> response_body;
    
    // 1. topics_responses_array
    std::vector<uint8_t> topics_responses_array;
    // 1.1 topics_responses_array_length
    uint32_t topics_responses_array_length = produce_request_body_[0]->topics_array_.topics_.size() + 1;
    std::vector<uint8_t> topics_responses_array_length_bytes = uint32_to_unsigned_varint(topics_responses_array_length);
    
    // 1.2 topics
    std::vector<uint8_t> topic_content_bytes;
    for (const auto& topic : produce_request_body_[0]->topics_array_.topics_) {
        // 1.2.1 topic_name
        std::vector<uint8_t> topic_name_bytes;
        std::vector<uint8_t> topic_name_length_bytes = uint32_to_unsigned_varint(topic.topic_name_.size() + 1);
        topic_name_bytes.insert(topic_name_bytes.end(), topic_name_length_bytes.begin(), topic_name_length_bytes.end());
        topic_name_bytes.insert(topic_name_bytes.end(), topic.topic_name_.begin(), topic.topic_name_.end());
        topic_content_bytes.insert(topic_content_bytes.end(), topic_name_bytes.begin(), topic_name_bytes.end());
        
        // 1.2.2 partitions_responses_array
        std::vector<uint8_t> partitions_responses_array;
        // array_length
        uint32_t partitions_responses_array_length = topic.partitions_array_.size() + 1;
        LOG_LOCATION << "partitions_responses_array_length: " << partitions_responses_array_length << std::endl;
        std::vector<uint8_t> partitions_responses_array_length_bytes = uint32_to_unsigned_varint(partitions_responses_array_length);
        partitions_responses_array.insert(partitions_responses_array.end(), partitions_responses_array_length_bytes.begin(), partitions_responses_array_length_bytes.end());
        // array_content
        for (const auto& partition : topic.partitions_array_) {
            // 1.2.2.1 partition_id
            // append_big_endian<int32_t>(partitions_responses_array, partition.partition_id_);
            // LOG_LOCATION << "partition_id_: " << partition.partition_id_ << std::endl;
            // 1.2.2.2 record_batches_array_data
            // std::vector<uint8_t> partition_bytes = partition.record_batches_array_raw_data_;
            // length
            // std::vector<uint8_t> array_length_bytes = uint32_to_unsigned_varint(partition.record_batches_array_.size() + 1);
            // partitions_responses_array.insert(partitions_responses_array.end(), array_length_bytes.begin(), array_length_bytes.end());
            // content
            std::vector<uint8_t> partition_bytes = partition.build_partition_response_body(topic.topic_name_);
            partitions_responses_array.insert(partitions_responses_array.end(), partition_bytes.begin(), partition_bytes.end());
            // 1.2.2.3 tag_buffer
            partitions_responses_array.push_back(partition.tag_buffer_);
        }
        topic_content_bytes.insert(topic_content_bytes.end(), partitions_responses_array.begin(), partitions_responses_array.end());
        
        // 1.2.3 tag_buffer
        topic_content_bytes.push_back(topic.tag_buffer_);
    }

    topics_responses_array.insert(topics_responses_array.end(), topics_responses_array_length_bytes.begin(), topics_responses_array_length_bytes.end());
    topics_responses_array.insert(topics_responses_array.end(), topic_content_bytes.begin(), topic_content_bytes.end());
    
    // 2. throttle_time_ms
    int32_t throttle_time_ms = 0;
    append_big_endian<int32_t>(topics_responses_array, throttle_time_ms);
    // 3. tag_buffer
    uint8_t tag_buffer = 0;
    topics_responses_array.push_back(tag_buffer);

    return topics_responses_array;
};

void Produce::Partition::parse_record_batches_raw_data() {
    Decoder decoder(record_batches_array_raw_data_);
    LOG_LOCATION << "record_batches_array_raw_data_.size: " << record_batches_array_raw_data_.size() << std::endl;
    // uint32_t record_batches_size = decoder.read_uint32_varint();
    // LOG_LOCATION << "record_batches_size: "<< record_batches_size << std::endl;
    for (int i = 0; decoder.pos() < decoder.size(); i++) {
        LOG_LOCATION << "decode[i]: " << i;
        LOG_LOCATION << "decoder.pos: " << decoder.pos() << "/" << decoder.size() << std::endl;
        RecordBatchProduce record_batch;
        record_batch.decode(decoder, LogType::TOPIC_RAW_DATA);
        record_batches_array_.push_back(record_batch);
    }
}

std::vector<uint8_t> Produce::Partition::build_partition_response_body(const std::string& topic_name) const {
    std::vector<uint8_t> partition_response_body;
    LOG_LOCATION << "record_batches_array_.size: " << record_batches_array_.size();
    // content
    for (const auto& record_batch : record_batches_array_) {
        LOG_LOCATION << "Partition ID: " << partition_id_ << std::endl;
        append_big_endian<int32_t>(partition_response_body, partition_id_);
        
        // Topic Validation && Partition Validation 
        //error_code | base_offset: validate if the topic_name exists
        
        int16_t error_code = 0;
        int64_t base_offset = record_batch.get_base_offset();
        int64_t log_append_time = -1;
        int64_t log_start_offset = 0;
        LOG_LOCATION << "base_offset: " << base_offset << std::endl;
        bool partition_exist = false;
        auto& metadata = MetadataManager::get_instance();

        // get the following field
        // | partition_id | topic_uuid | directories_array |
        auto topic_name_partitions = metadata.get_topic_partitions(topic_name);
        for (auto& partition : topic_name_partitions) {
            auto pointer = std::dynamic_pointer_cast<PartitionRecord>(partition);
            if (partition_id_ == pointer->get_partition_id()) {
                partition_exist = true;
                LOG_LOCATION << "partition_id exists" << std::endl;
            }
        }
        if (metadata.is_topic_exist(topic_name) && partition_exist) {
            LOG_LOCATION << "TOPIC_NAME: " << topic_name << " exists! " << std::endl;
            base_offset = 0;
        } else {
            LOG_LOCATION << "TOPIC_NAME: " << topic_name << " not exists! " << std::endl;
            error_code = 3;
            base_offset = -1;
            log_append_time = -1;
            log_start_offset = -1;
        }

        
        
        append_big_endian<int16_t>(partition_response_body, error_code); // error_code
        LOG_LOCATION << "base_offset: " << base_offset << std::endl;
        append_big_endian<int64_t>(partition_response_body, base_offset); // base_offset
        
        append_big_endian<int64_t>(partition_response_body, log_append_time); // log_append_time, for error_code = 3, log_append_time is -1
        append_big_endian<int64_t>(partition_response_body, log_start_offset); // log_start_offset, for error_code = 3, log_append_time is -1
        
        //TODO: Record_errors_array (for now it's null)
        // std::vector<uint8_t> record_error_array_len = uint32_to_unsigned_varint(0);
        // partition_response_body.insert(partition_response_body.end(), record_error_array_len.begin(), record_error_array_len.end());

        append_big_endian<uint8_t> (partition_response_body, 0); // ERROR_MESSAGE: COMPACT_NULLABLE_STRING, for now it's null
        append_big_endian<uint8_t> (partition_response_body, 0); // TAG_BUFFER
    }
    return partition_response_body;
}

void Produce::RecordBatchProduce::decode(Decoder& decoder, LogType log_type) {
    base_offset_ = decoder.read_int64();
    base_offset_ = -1;
    LOG_LOCATION << "base_offset: " << base_offset_ << std::endl;
    batch_length_ = decoder.read_int32();
    partition_leader_epoch_ = decoder.read_int32();
    magic_byte_ = decoder.read_int8();
    crc_ = decoder.read_int32();
    attributes_ = decoder.read_int16();
    last_offset_delta_ = decoder.read_int32();
    first_timestamp_ = decoder.read_int64();
    last_timestamp_ = decoder.read_int64();
    producer_id_ = decoder.read_int64();
    producer_epoch_ = decoder.read_int16();
    base_sequence_ = decoder.read_int32();
    records_length_ = decoder.read_int32();
    LOG_LOCATION << "records_len: " << records_length_ << std::endl;
    for (int i = 0; i < records_length_; i++) {
        Record record;
        record.decode(decoder, log_type);
        records_.push_back(record);
    }
}


std::vector<uint8_t> ProduceApi::get_record_batches() {
    // path: <log-dir>/<topic-name>-<partition-index>/00000000000000000000.log
    std::string log_dir = MetadataManager::get_instance().get_log_dir(); // <log-dir>

    for (std::shared_ptr<ProduceRequestBody> reqbody : produce_request_body_) {
        std::vector<Topic> topics = reqbody->topics_array_.topics_;
        for (Topic topic : topics) {
            std::string topic_name = topic.topic_name_; // <topic-name>
            std::cout << ">>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>" << std::endl;
            INFO_LOCATION << "topic_name: " << topic_name << std::endl;
            std::vector<Partition> partitions = topic.partitions_array_;
            for (auto partition : partitions) {
                std::vector<RecordBatchProduce> record_batches = partition.record_batches_array_;
                int32_t partition_id = partition.partition_id_;
                std::cout << "partition_id: " << partition_id << std::endl; // <partition-index>

                std::string path = log_dir + "/" + topic_name + "-" + std::to_string(partition_id) + "/" + "00000000000000000000.log";
                std::vector<uint8_t> buffer = partition.record_batches_array_raw_data_;
                int ret = write_partition_to_disk(path, buffer);
                if (ret != 0) {
                    continue;
                }
                // std::ofstream file(path, std::ios::binary);
                // if (!file.is_open()) {
                //     LOG_LOCATION << "Failed open file: " << path << std::endl;
                //     continue;
                // }
                // file.write(
                //     reinterpret_cast<const char*>(buffer.data()), 
                //     buffer.size()
                // );

                LOG_LOCATION << "PATH: " << path << std::endl; 
                for (auto record : record_batches) {
                    record.print_record_batch();
                }
            }
            std::cout << "<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<" << std::endl << std::endl;
        }        
    }
    return {};
}

int ProduceApi::write_partition_to_disk(const std::string& path, const std::vector<uint8_t>& buffer) {
    std::ofstream file(path, std::ios::binary);
    if (!file.is_open()) {
        LOG_LOCATION << "Failed open file: " << path << std::endl;
        return 1;
    }
    file.write(
        reinterpret_cast<const char*>(buffer.data()), 
        buffer.size()
    );
    return 0;
}

void RecordBatchProduce::print_record_batch() { 
    // std::cout << ">>>>>>>>>>>> RecordBatchI >>>>>>>>>>>>" << std::endl;
    std::cout << "base_offset: " << base_offset_ << std::endl;
    std::cout << "batch_length: " << batch_length_ << std::endl;
    std::cout << "partition_leader_epoch: " << partition_leader_epoch_ << std::endl;
    printf("magic_byte: 0x%02x\n", magic_byte_);
    printf("crc: 0x%08x\n", crc_);
    printf("attributes: 0x%02x\n", attributes_);
    std::cout << "attributes: " << attributes_ << std::endl;
    std::cout << "last_offset_delta: " << last_offset_delta_ << std::endl;
    std::cout << "first_timestamp: " << first_timestamp_ << std::endl;
    std::cout << "last_timestamp: " << last_timestamp_ << std::endl;
    printf("producer_id: 0x%016x\n", static_cast<uint64_t>(producer_id_));
    std::cout << "producer_id: " << producer_id_ << std::endl;
    std::cout << "producer_epoch: " << producer_epoch_ << std::endl;
    std::cout << "base_sequence: " << base_sequence_ << std::endl;
    std::cout << "records_length_: " << records_length_ << std::endl;
    
    for (size_t i = 0; i < records_.size(); i++) {
        printf(">>>>>>>> Record[%ld]: >>>>>>>>\n", i);
        records_[i].print_record();
        printf("<<<<<<<< Record[%ld]: <<<<<<<<\n", i);
    }

    // std::cout << "<<<<<<<<<<<< RecordBatchI <<<<<<<<<<<<" << std::endl;
}