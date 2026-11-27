#include "../include/metadata_manager.h"
#include <array>
#include <cstdint>
#include <memory>
size_t MetadataManager::TopicIdHash::operator()(const std::array<uint8_t, 16>& id) const{
    std::string_view id_view(reinterpret_cast<const char*>(id.data()), id.size());
    return std::hash<std::string_view>{}(id_view);
}

void MetadataManager::fill_topic_id_map(const std::shared_ptr<TopicRecord>& value) {
    std::string topic_name = value->get_topic_name();
    std::array<uint8_t, 16> topic_uuid = value->get_topic_uuid();
    topic_name_to_uuid_[topic_name] = topic_uuid;
}

void MetadataManager::print() {
    for (auto& [topic_name, topic_uuid] : topic_name_to_uuid_) {
        std::cout << "----- topic_name: " << topic_name << " topic_uuid: ";
        for (auto& byte : topic_uuid) {
            std::cout << std::hex << static_cast<int>(byte);
        }
        std::cout << " -----";
        std::cout << std::endl;
    }
    for (auto& [topic_uuid_vector, partition_value_vector] : topic_uuid_to_partitions_) {
        std::cout << "*****" << std::endl;
        std::cout << "topic_uuid: ";
        for (auto& byte : topic_uuid_vector) {
            std::cout << std::hex << static_cast<int>(byte);
        }
        std::cout << std::endl;
        for (auto& value : partition_value_vector) {
            std::cout << "partition_id: " << std::dynamic_pointer_cast<PartitionRecord>(value)->get_partition_id() << std::endl;
        }
    }
}

bool MetadataManager::is_topic_exist(const std::string& topic_name) const{
    // std::lock_guard<std::mutex> lock(mutex_);
    return topic_name_to_uuid_.find(topic_name) != topic_name_to_uuid_.end();
}

bool MetadataManager::is_topic_exist(const std::array<uint8_t, 16>& topic_uuid) const {
    // std::lock_guard<std::mutex> lock(mutex_);
    return topic_uuid_to_partitions_.find(topic_uuid) != topic_uuid_to_partitions_.end();
}
std::vector<std::shared_ptr<Value>> MetadataManager::get_topic_partitions(const std::string& topic_name) {
    std::array<uint8_t, 16> topic_uuid = topic_name_to_uuid_[topic_name];
    std::vector<std::shared_ptr<Value>> partition_value_vector = topic_uuid_to_partitions_[topic_uuid];
    return partition_value_vector;
} 

std::vector<std::shared_ptr<Value>> MetadataManager::get_topic_partitions(const std::array<uint8_t, 16>& topic_uuid) const{
    // std::vector<std::shared_ptr<Value>> partition_value_vector = topic_uuid_to_partitions_[topic_uuid];
    auto it = topic_uuid_to_partitions_.find(topic_uuid);
    if (it == topic_uuid_to_partitions_.end()) {
        return {};
    }

    return it->second;
}
std::array<uint8_t, 16> MetadataManager::get_topic_uuid(const std::string& topic_name) {
    return topic_name_to_uuid_[topic_name];
}
void MetadataManager::fill(const std::vector<RecordBatchI>& record_batch_list) { 
    for (const auto& record_batch : record_batch_list) {
        std::vector<std::shared_ptr<Record>> records = record_batch.get_records();
        for (auto& record : records) {
            auto value = record->get_value();
            switch (value->get_type()) {
                case 0x0c: // FeatureLevelRecord
                {
                    break;
                }

                case 0x02: // TopicRecord
                {
                    auto record_value = std::dynamic_pointer_cast<TopicRecord>(value);
                    MetadataManager::fill_topic_id_map(record_value);
                    break;
                }
                    
                case 0x03: // PartitionRecord
                {
                    auto record_value = std::dynamic_pointer_cast<PartitionRecord>(value);
                    std::array<uint8_t, 16> topic_uuid = record_value->get_topic_uuid();
                    topic_uuid_to_partitions_[topic_uuid].push_back(value);
                    break;
                }

                default:
                    std::cout << "Unknown record type: " << std::hex << value->get_type() << std::endl;
                    break;
            }
        }
    }
}

