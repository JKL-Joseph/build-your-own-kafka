#include "../include/metadata_manager.h"
size_t MetadataManager::TopicIdHash::operator()(const std::array<uint8_t, 16>& id) {
    std::string_view id_view(reinterpret_cast<const char*>(id.data()), id.size());
    return std::hash<std::string_view>{}(id_view);
}

void MetadataManager::fill(const std::vector<RecordBatchI>& record_batch_list) { 
    for (const auto& record_batch : record_batch_list) {
        std::vector<std::unique_ptr<Record>> records = record_batch.get_records();
        
    }
}