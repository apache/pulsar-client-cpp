/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
#include <gtest/gtest.h>
#include <pulsar/Client.h>
#include <pulsar/MessageBuilder.h>

#include <stdexcept>
#include <string>

#include "PulsarFriend.h"
#include "lib/MessageImpl.h"

using namespace pulsar;
TEST(MessageTest, testMessageContents) {
    MessageBuilder msgBuilder1;
    std::string content = "my-content";
    msgBuilder1.setContent(content);
    Message msg = msgBuilder1.build();
    ASSERT_EQ(content, msg.getDataAsString());
    ASSERT_EQ(content.length(), msg.getLength());
    ASSERT_EQ(content, std::string((char*)msg.getData(), msg.getLength()));

    MessageBuilder msgBuilder2;
    std::string myContents = "mycontents";
    msgBuilder2.setContent(myContents.c_str(), myContents.length());
    msg = msgBuilder2.build();
    ASSERT_EQ(myContents, std::string((char*)msg.getData(), msg.getLength()));
    ASSERT_NE(myContents.c_str(), (char*)msg.getData());
    ASSERT_EQ(myContents, msg.getDataAsString());
    ASSERT_EQ(std::string("mycontents").length(), msg.getLength());
    ASSERT_TRUE(msg.getProducerName().empty());
}

TEST(MessageTest, testAllocatedContents) {
    MessageBuilder msgBuilder;
    std::string str = "content";
    char* content = new char[str.length() + 1];
    strncpy(content, str.c_str(), str.length());
    msgBuilder.setAllocatedContent(content, str.length());
    Message msg = msgBuilder.build();
    ASSERT_FALSE(strncmp("content", (char*)msg.getData(), msg.getLength()));
    ASSERT_EQ(content, (char*)msg.getData());
    delete[] content;
}

template <typename Map>
bool compareMaps(const Map& lhs, const Map& rhs) {
    return lhs.size() == rhs.size() && std::equal(lhs.begin(), lhs.end(), rhs.begin());
}

TEST(MessageTest, testProperties) {
    MessageBuilder msgBuilder1;
    msgBuilder1.setProperty("property1", "value1");
    Message msg = msgBuilder1.build();
    ASSERT_EQ(msg.getProperty("property1"), "value1");

    MessageBuilder msgBuilder2;
    Message::StringMap stringMap;
    stringMap.insert(std::pair<std::string, std::string>("p1", "v1"));
    stringMap.insert(std::pair<std::string, std::string>("p2", "v2"));
    stringMap.insert(std::pair<std::string, std::string>("p3", "v3"));
    msgBuilder2.setProperties(stringMap);
    msg = msgBuilder2.build();
    ASSERT_EQ(msg.getProperty("p1"), "v1");
    ASSERT_EQ(msg.getProperty("p2"), "v2");
    ASSERT_EQ(msg.getProperty("p3"), "v3");
    ASSERT_TRUE(compareMaps(msg.getProperties(), stringMap));
}

TEST(MessageTest, testMessageBuilder) {
    std::string value;
    value.resize(1024, 'x');
    const void* originalAddress = &value[0];
    {
        auto msg = MessageBuilder().setContent(value).build();
        ASSERT_NE(msg.getData(), originalAddress);
    }
    {
        auto msg = MessageBuilder().setContent(value.data(), value.length()).build();
        ASSERT_NE(msg.getData(), originalAddress);
    }
    {
        auto msg = MessageBuilder().setAllocatedContent(&value[0], value.length()).build();
        ASSERT_EQ(msg.getData(), originalAddress);
    }
    {
        auto msg = MessageBuilder().setContent(std::move(value)).build();
        ASSERT_EQ(msg.getData(), originalAddress);
    }
}

TEST(MessageTest, testMessageImplKeyValuePayloadCovert) {
    const char* keyContent = "keyContent";
    const char* valueContent = "valueContent";

    std::string jsonSchema =
        R"({"type":"record","name":"cpx","fields":[{"name":"re","type":"double"},{"name":"im","type":"double"}]})";
    SchemaInfo keySchema(JSON, "key-json", jsonSchema);
    SchemaInfo valueSchema(JSON, "value-json", jsonSchema);

    // test inline encoding type.
    {
        SchemaInfo keyValueSchema(keySchema, valueSchema, KeyValueEncodingType::INLINE);
        MessageImpl msgImpl;
        std::shared_ptr<KeyValueImpl> keyValuePtr = std::make_shared<KeyValueImpl>(keyContent, valueContent);
        msgImpl.keyValuePtr = keyValuePtr;
        ASSERT_TRUE(msgImpl.convertKeyValueToPayload(keyValueSchema));
        ASSERT_EQ(msgImpl.payload.readableBytes(), 30);
        ASSERT_EQ(msgImpl.getPartitionKey(), "");

        MessageImpl deMsgImpl;
        deMsgImpl.payload = msgImpl.payload;
        ASSERT_TRUE(deMsgImpl.convertPayloadToKeyValue(keyValueSchema));

        ASSERT_EQ(deMsgImpl.keyValuePtr->getKey(), keyContent);
        ASSERT_EQ(deMsgImpl.keyValuePtr->getValueAsString(), valueContent);
    }

    // test separated encoding type.
    {
        SchemaInfo keyValueSchema(keySchema, valueSchema, KeyValueEncodingType::SEPARATED);
        MessageImpl msgImpl;
        std::shared_ptr<KeyValueImpl> keyValuePtr = std::make_shared<KeyValueImpl>(keyContent, valueContent);
        msgImpl.keyValuePtr = keyValuePtr;
        ASSERT_TRUE(msgImpl.convertKeyValueToPayload(keyValueSchema));
        ASSERT_EQ(msgImpl.payload.readableBytes(), 12);
        ASSERT_EQ(msgImpl.getPartitionKey(), keyContent);

        MessageImpl deMsgImpl;
        deMsgImpl.payload = msgImpl.payload;
        ASSERT_TRUE(deMsgImpl.convertPayloadToKeyValue(keyValueSchema));

        ASSERT_EQ(deMsgImpl.keyValuePtr->getKey(), "");
        ASSERT_EQ(deMsgImpl.keyValuePtr->getValueAsString(), valueContent);
    }
}

TEST(MessageTest, testTruncatedInlineKeyValuePayload) {
    const SchemaInfo schema(SchemaInfo{}, SchemaInfo{}, KeyValueEncodingType::INLINE);
    const auto payload = KeyValueImpl("key1", "value").getContent(KeyValueEncodingType::INLINE);
    auto message = MessageBuilder().build();
    auto& impl = PulsarFriend::getMessageImpl(message);

    for (uint32_t size = 0; size < payload.readableBytes(); ++size) {
        impl.payload = payload.slice(0, size);
        ASSERT_FALSE(impl.convertPayloadToKeyValue(schema)) << "Payload size: " << size;
        EXPECT_THROW(message.getKeyValueData(), std::invalid_argument) << size;
        EXPECT_FALSE(impl.convertKeyValueToPayload(schema)) << size;
        EXPECT_EQ(std::string(payload.data(), size), message.getDataAsString()) << size;
    }

    impl.payload = payload;
    ASSERT_TRUE(impl.convertPayloadToKeyValue(schema));
    const auto pair = message.getKeyValueData();
    EXPECT_EQ(pair.getKey(), "key1");
    EXPECT_EQ(pair.getValueAsString(), "value");
    EXPECT_TRUE(impl.convertKeyValueToPayload(schema));
}

TEST(MessageTest, testGetTopicNameOnProducerMessage) {
    auto msg = MessageBuilder().setContent("test").build();
    ASSERT_TRUE(msg.getTopicName().empty());
}

TEST(MessageTest, testReplicationMetadataAccessors) {
    auto msg = MessageBuilder().setContent("test").build();
    ASSERT_FALSE(msg.getReplicatedFrom().has_value());

    PulsarFriend::getMessageMetadata(msg).set_replicated_from("us-west1");

    const auto replicatedFrom = msg.getReplicatedFrom();
    ASSERT_TRUE(replicatedFrom.has_value());
    ASSERT_EQ(*replicatedFrom.value(), "us-west1");
}

TEST(MessageTest, testNullValueMessage) {
    {
        auto msg = MessageBuilder().setContent("test").build();
        ASSERT_FALSE(msg.hasNullValue());
    }

    {
        auto msg = MessageBuilder().setNullValue().setPartitionKey("key1").build();
        ASSERT_TRUE(msg.hasNullValue());
        ASSERT_EQ(msg.getLength(), 0);
        ASSERT_EQ(msg.getPartitionKey(), "key1");
    }

    {
        auto msg = MessageBuilder().setPartitionKey("key2").setNullValue().build();
        ASSERT_TRUE(msg.hasNullValue());
        ASSERT_EQ(msg.getPartitionKey(), "key2");
    }
}

TEST(MessageTest, testEmptyMessage) {
    auto msg = MessageBuilder().build();
    ASSERT_FALSE(msg.hasNullValue());
    ASSERT_EQ(msg.getLength(), 0);
}

TEST(MessageTest, testEmptyStringNotNullValue) {
    // Empty string message - has content set to ""
    auto emptyStringMsg = MessageBuilder().setContent("").build();
    ASSERT_FALSE(emptyStringMsg.hasNullValue());
    ASSERT_EQ(emptyStringMsg.getLength(), 0);
    ASSERT_EQ(emptyStringMsg.getDataAsString(), "");

    // Null value message - explicitly marked as null
    auto nullValueMsg = MessageBuilder().setNullValue().setPartitionKey("key").build();
    ASSERT_TRUE(nullValueMsg.hasNullValue());
    ASSERT_EQ(nullValueMsg.getLength(), 0);

    // Both have length 0, but they are semantically different
    // Empty string: the value IS an empty string
    // Null value: the value does not exist (tombstone for compaction)
}
