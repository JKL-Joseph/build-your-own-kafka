#ifndef METADATA_MANAGER_H
#define METADATA_MANAGER_H
#include "data.h"
#include <cstdint>
#include <memory>
#include <unordered_map>
#include <vector>

class MetadataManager {
public:
    MetadataManager() = default;
    ~MetadataManager() = default;

    static MetadataManager& get_instance() {static MetadataManager instance; return instance; };
    MetadataManager(MetadataManager&&) = default;
    MetadataManager& operator=(MetadataManager&&) = default;

    void fill(const std::vector<RecordBatchI>& record_batch_list);
    void fill_topic_id_map(const std::shared_ptr<TopicRecord>& value);
    void print();

    std::vector<std::shared_ptr<Value>> get_topic_partitions(const std::string& topic_name);
    std::vector<std::shared_ptr<Value>> get_topic_partitions(const std::array<uint8_t, 16>& topic_uuid) const;
    std::array<uint8_t, 16> get_topic_uuid(const std::string& topic_name);
    
    bool is_topic_exist(const std::string& topic_name) const;
    bool is_topic_exist(const std::array<uint8_t, 16>& topic_uuid) const;
    
    std::unordered_map<std::string, std::array<uint8_t, 16>> get_topic_name_to_uuid() const {return topic_name_to_uuid_;};

    void set_log_dir(std::string path) {log_dir_ = path;};
    std::string get_log_dir() {return log_dir_;};
private:
    struct TopicIdHash{
        size_t operator()(const std::array<uint8_t, 16>& topic_uuid) const;
    };    
    std::unordered_map<std::string, std::array<uint8_t, 16>> topic_name_to_uuid_; // Topic: Name ---> UUID
    std::unordered_map<std::array<uint8_t, 16>, std::vector<std::shared_ptr<Value>>, TopicIdHash> topic_uuid_to_partitions_; // Topic: UUID ---> Partitions
    
    std::string log_dir_;
};


#endif