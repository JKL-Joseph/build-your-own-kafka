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

    // std::vector<std::string> request_topic_names;
    // std::vector<std::vector<uint8_t>> topic_raw_data;
    // std::cout << "Received DescribeTopicPartitions request" << std::endl;
    // for (uint32_t i = 0; i < req_length_varint; i++) {
    //     std::string topic_name;
    //     uint8_t topic_name_length;
    //     recv_all(client_fd, &topic_name_length, sizeof(topic_name_length));
    //     std::cout << "topic_name_length: " << (int)topic_name_length << std::endl;
    //     std::vector<uint8_t> topic_name_bytes(topic_name_length + 1);
    //     recv_all(client_fd, topic_name_bytes.data(), topic_name_length + 1);
    //     topic_name = std::string(topic_name_bytes.begin(), topic_name_bytes.end() - 1);
    //     topic_raw_data.push_back(topic_name_bytes);
    //     std::cout << "i: " << i << std::endl;
    //     std::cout << "topic_name: " << topic_name << std::endl;
    // }
    // 1.3 read the tag field
    uint8_t tagfield;
    recv_all(client_fd, &tagfield, 1);
    
    int16_t req_api_version = static_cast<int16_t>(request_api_api_version_received[0]) << 8
                                | static_cast<int16_t>(request_api_api_version_received[1]);

    uint32_t correlation_id = 7;
    int16_t error_code = 0;
    if (req_api_version > 4 | req_api_version < 0) { 
        error_code = 35;
    }
    
    std::vector<uint8_t> response;
    // 1 message size
    
    // append_big_endian<uint32_t>(response, message_size);

    // 2 header: correlation_id (only)
    


    // 3 ApiVersions Response Body
    // error_code | api_keys | throttle_time_ms | TAG_BUFFER
    std::vector<uint8_t> api_versions_response_body;
    // 3.1 error code
    append_big_endian<int16_t>(api_versions_response_body, error_code);
    // 3.2 api keys: api_keys array length
    std::vector<uint8_t> api_keys;
    append_big_endian<uint8_t>(api_keys, (uint8_t)3);       // api_keys array length
    //      ApiVersions
    // append_big_endian<int16_t>(api_keys, (int16_t)(0x12));  // api_key
    // append_big_endian<int16_t>(api_keys, (int16_t)0);       // min_version
    // append_big_endian<int16_t>(api_keys, (int16_t)4);       // max_version
    // append_big_endian<uint8_t>(api_keys, (uint8_t)0);       // tag_buffer
    //      DescribeTopicPartitions
    append_big_endian<int16_t>(api_keys, (int16_t)(75));    // api_key
    append_big_endian<int16_t>(api_keys, (int16_t)0);       // min_version
    append_big_endian<int16_t>(api_keys, (int16_t)0);       // max_version
    append_big_endian<uint8_t>(api_keys, (uint8_t)0);       // tag_buffer
    
    api_versions_response_body.insert(api_versions_response_body.end(), api_keys.begin(), api_keys.end());
    // 4 throttle_time_ms
    append_big_endian<int32_t>(api_versions_response_body, (int32_t)0);
    // 5 tag_buffer
    append_big_endian<uint8_t>(api_versions_response_body, (uint8_t)0);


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
    // append_big_endian<uint8_t>(deribe_topic_partitions_response_body, (uint8_t)topic_raw_data.size() + 1); // length
    // for (auto& topic_raw_data_item : topic_raw_data) { 
    //     append_big_endian<int16_t>(deribe_topic_partitions_response_body, (int16_t)3); // err_code
    //     append_big_endian<uint8_t>(deribe_topic_partitions_response_body, (uint8_t)topic_raw_data_item.size() - 1); // topic_name_len
    //     deribe_topic_partitions_response_body.insert(deribe_topic_partitions_response_body.end(),
    //                                      topic_raw_data_item.begin(), topic_raw_data_item.end() - 1);
        
        
        
    //     std::array<uint8_t, 16> uuid{};
    //     deribe_topic_partitions_response_body.insert(deribe_topic_partitions_response_body.end(), uuid.begin(), uuid.end());
    //     // append_big_endian<int16_t>(deribe_topic_partitions_response_body, (int16_t)0); // topic_id
        
    //     append_big_endian<uint8_t>(deribe_topic_partitions_response_body, (uint8_t)0); // is_internal
    //     append_big_endian<uint8_t>(deribe_topic_partitions_response_body, (uint8_t)1); // partition_count empty for now
    //     append_big_endian<int32_t>(deribe_topic_partitions_response_body, (int32_t)0); // topic_authorized_operations
    //     append_big_endian<uint8_t>(deribe_topic_partitions_response_body, (uint8_t)0); // tag_buffer
    // }
    //     3 next_cursor
    append_big_endian<int8_t>(deribe_topic_partitions_response_body, (int8_t)-1);
    //     4 tag_buffer
    append_big_endian<uint8_t>(deribe_topic_partitions_response_body, (uint8_t)0);

    // build the response
    // 1 message_size
    // 2 header
    // 3 body
    int32_t message_size;
    message_size = deribe_topic_partitions_response_body.size() + 5;
    std::cout << "message size:"<< message_size << std::endl;
    append_big_endian<int32_t>(response, message_size);
    response.insert(response.end(), correlation_id_received.begin(), correlation_id_received.end());
    response.push_back((uint8_t)(0x00));
    response.insert(response.end(), deribe_topic_partitions_response_body.begin(), deribe_topic_partitions_response_body.end());


    send_all(client_fd, response.data(), response.size());
    
    close(client_fd);

    close(server_fd);
    return 0;
}