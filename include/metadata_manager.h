#ifndef METADATA_MANAGER_H
#define METADATA_MANAGER_H
#include "data.h"
#include <cstdint>
#include <unordered_map>
#include <vector>

class MetadataManager {
public:
    MetadataManager() = default;
    ~MetadataManager() = default;

    MetadataManager(MetadataManager&&) = default;
    MetadataManager& operator=(MetadataManager&&) = default;
    
    void fill(const std::vector<RecordBatchI>& record_batch_list);
private:
    struct TopicIdHash{
        size_t operator()(const std::array<uint8_t, 16>& topic_uuid);
    };    
    std::unordered_map<std::string, std::array<uint8_t, 16>> topic_name_to_uuid_; // Topic: Name ---> UUID
    std::unordered_map<std::array<uint8_t, 16>, std::vector<std::unique_ptr<Value>>, TopicIdHash> topic_uuid_to_partitions_; // Topic: UUID ---> Partitions
    
};


#endif