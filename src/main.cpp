#include <array>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <netdb.h>
#include <string>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <vector>
#include "../include/data.h"
#include "../include/metadata_manager.h"
#include <filesystem>
#include <fstream>
int main(int argc, char* argv[]) {
    // Disable output buffering
    std::cout << std::unitbuf;
    std::cerr << std::unitbuf;

    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        std::cerr << "Failed to create server socket: " << std::endl;
        return 1;
    }

    // Since the tester restarts your program quite often, setting SO_REUSEADDR
    // ensures that we don't run into 'Address already in use' errors
    int reuse = 1;
    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) {
        close(server_fd);
        std::cerr << "setsockopt failed: " << std::endl;
        return 1;
    }

    struct sockaddr_in server_addr{};
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(9092);

    if (bind(server_fd, reinterpret_cast<struct sockaddr*>(&server_addr), sizeof(server_addr)) != 0) {
        close(server_fd);
        std::cerr << "Failed to bind to port 9092" << std::endl;
        return 1;
    }

    int connection_backlog = 5;
    if (listen(server_fd, connection_backlog) != 0) {
        close(server_fd);
        std::cerr << "listen failed" << std::endl;
        return 1;
    }

    std::cout << "Waiting for a client to connect...\n";

    struct sockaddr_in client_addr{};
    socklen_t client_addr_len = sizeof(client_addr);

    // You can use print statements as follows for debugging, they'll be visible when running tests.
    std::cerr << "Logs from your program will appear here!\n";
    
    // TODO: Uncomment the code below to pass the first stage
    // 
    int client_fd = accept(server_fd, reinterpret_cast<struct sockaddr*>(&client_addr), &client_addr_len);
    std::cout << "Client connected\n";
    
    // receive the request
    // | Message_size | Header | Body |
    std::array<uint8_t, 4> message_size_received;
    // header (V2)
    std::array<uint8_t, 2> request_api_key_received;
    std::array<uint8_t, 2> request_api_api_version_received;
    std::array<uint8_t, 4> correlation_id_received;
    std::array<uint8_t, 2> client_id_len_reccvived;
    std::vector<uint8_t> client_id;
    std::array<uint8_t, 1> header_tag_buffer;
    // 
    recv_all(client_fd, message_size_received.data(), message_size_received.size());
    recv_all(client_fd, request_api_key_received.data(), request_api_key_received.size());
    recv_all(client_fd, request_api_api_version_received.data(), request_api_api_version_received.size());
    recv_all(client_fd, correlation_id_received.data(), correlation_id_received.size());
    recv_all(client_fd, client_id_len_reccvived.data(), client_id_len_reccvived.size());
    int16_t client_id_length = (static_cast<uint16_t>(client_id_len_reccvived[0]) << 8) | static_cast<uint16_t>(client_id_len_reccvived[1]);
    if (client_id_length > 0) {
        client_id.resize(client_id_length);
        recv_all(client_fd, client_id.data(), client_id.size());
        std::cout << "client_id: " << std::string(client_id.begin(), client_id.end()) << std::endl;
    }
    recv_all(client_fd, header_tag_buffer.data(), header_tag_buffer.size());
    int16_t api_key = (((uint16_t)request_api_key_received[0]) << 8 | (uint16_t)request_api_key_received[1]);
    std::cout << "api_key: " << api_key << std::endl;

    
    

    std::string cluster_metadata_path = "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log";
    // RecordBatch record_batch(cluster_metadata_path);
    // int64_t baseoffset = record_batch.read_base_offset();
    // auto batch_length = record_batch.read_batch_length();
    // auto par_leader_epoch = record_batch.read_partition_leader_epoch();
    // auto magic_byte = record_batch.read_magic();
    Decoder decoder(read_file(cluster_metadata_path));
    
    std::vector<RecordBatchI> record_batch_list;
    int cnt = 0;
    while (decoder.pos() < decoder.size()) {
        std::cout << "pos: " << decoder.pos() << "buf_size: " << decoder.size() << std::endl;
        RecordBatchI record_batch;
        record_batch.decode(decoder);
        
        printf(">>>>>>>>>>>> RecordBatchI[%d] >>>>>>>>>>>>\n", cnt);
        record_batch.print_record_batch();
        printf("<<<<<<<<<<<< RecordBatchI[%d] <<<<<<<<<<<<\n", cnt++);
        record_batch_list.push_back(std::move(record_batch)); 
    }
    
    MetadataManager metadata_manager;
    metadata_manager.fill(record_batch_list);
    metadata_manager.print();
    // std::cout << "baseoffset: " << baseoffset << std::endl;
    // std::cout << "batch length: " << batch_length << std::endl;
    // std::cout << "partition leader epoch: " << par_leader_epoch << std::endl;
    // std::cout << "magic byte: " << (int)magic_byte << std::endl;
    // std::cout << "crc: " << record_batch.read_crc() << std::endl; 
    // std::cout << "attributes: " << record_batch.read_attributes() << std::endl;
    // std::cout << "last offset delta: " << record_batch.read_last_offset_delta() << std::endl;
    // std::cout << "base timestamp: " << record_batch.read_base_timestamp() << std::endl;
    // std::cout << "max timestamp: " << record_batch.read_max_timestamp() << std::endl;
    // std::cout << "producer id: " << record_batch.read_producer_id() << std::endl;
    // std::cout << "producer epoch: " << record_batch.read_producer_epoch() << std::endl;
    // std::cout << "base sequence: " << record_batch.read_base_sequence() << std::endl;
    // std::cout << "records length: " << record_batch.read_records_length() << std::endl;
    // std::cout << "record_length: " << record_batch.record_length() << std::endl;
    // std::cout << "record attributes: " << (int)record_batch.record_attributes() << std::endl;
    // std::cout << "timestamp delta: " << record_batch.record_timestamp_delta() << std::endl;
    // std::cout << "offset delta: " << record_batch.record_offset_delta() << std::endl;
    // std::cout << "key length: " << record_batch.record_key_length() << std::endl;
    // std::cout << "value length: " << record_batch.record_value_length() << std::endl;
    // std::cout << "value frame version: " << (int)record_batch.record_value_frame_version() << std::endl;
    // std::cout << "value type: " << (int)record_batch.record_value_type() << std::endl;
    // std::cout << "value version: " << (int)record_batch.record_value_version() << std::endl;
    // std::cout << "value name length: " << record_batch.record_value_name_length() << std::endl;
    // std::cout << "value name: " << record_batch.record_value_name() << std::endl;
    // std::cout << "value feature level: " << record_batch.record_value_feature_level() << std::endl; 
    // std::cout << "value tagged fields cnt: " << record_batch.record_value_tagged_fields_count() << std::endl;
    std::vector<uint8_t> response;
    std::vector<uint8_t> response_body;    
    if (api_key == 75) { // "DescribeTopicPartitions" request
        auto parse_descri_topic_req = parse_describe_topic_partitions_req(client_fd);
        response_body = build_describe_topic_partitions_body(parse_descri_topic_req.topic_names, metadata_manager);
    } else if (api_key == 18) { // "ApiVersions" request
        int16_t req_api_version = static_cast<int16_t>(request_api_api_version_received[0]) << 8
                                | static_cast<int16_t>(request_api_api_version_received[1]);
        int16_t error_code = 0;
        if (req_api_version > 4 || req_api_version < 0) { 
            error_code = 35;
        }
        response_body = build_api_version_res_body(error_code);
    }

    // build the response
    // 1 message_size
    // 2 header
    // 3 body
    int32_t message_size;
    message_size = response_body.size() + ((api_key == 75) ? 5 : 4);
    std::cout << "message size: "<< message_size << std::endl;
    append_big_endian<int32_t>(response, message_size);
    response.insert(response.end(), correlation_id_received.begin(), correlation_id_received.end());
    if (api_key == 75) response.push_back((uint8_t)(0x00));
    response.insert(response.end(), response_body.begin(), response_body.end());


    send_all(client_fd, response.data(), response.size());
    
    close(client_fd);

    close(server_fd);
    return 0;
}