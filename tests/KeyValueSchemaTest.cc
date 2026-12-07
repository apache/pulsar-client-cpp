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

#include <chrono>
#include <utility>
#include <vector>

#include "PulsarFriend.h"
#include "WaitUtils.h"
#include "lib/LogUtils.h"

using namespace pulsar;

static const std::string lookupUrl = "pulsar://localhost:6650";

// NOTE: Here we use int instead of KeyValueEncodingType because of a bug of GTest with GCC 11, see
// https://github.com/google/googletest/issues/4079
class KeyValueSchemaTest : public ::testing::TestWithParam<int> {
   public:
    void TearDown() override { client.close(); }

    KeyValueEncodingType getEncodingType() const { return static_cast<KeyValueEncodingType>(GetParam()); }

    void createProducer(const std::string& topic, Producer& producer) {
        ProducerConfiguration configProducer;
        configProducer.setSchema(getKeyValueSchema());
        configProducer.setBatchingEnabled(false);
        ASSERT_EQ(ResultOk, client.createProducer(topic, configProducer, producer));
    }

    void createConsumer(const std::string& topic, Consumer& consumer) {
        ConsumerConfiguration configConsumer;
        configConsumer.setSchema(getKeyValueSchema());
        ASSERT_EQ(ResultOk, client.subscribe(topic, "sub-kv", configConsumer, consumer));
    }

    SchemaInfo getKeyValueSchema() {
        SchemaInfo keySchema(JSON, "key-json", jsonSchema);
        SchemaInfo valueSchema(JSON, "value-json", jsonSchema);
        return SchemaInfo(keySchema, valueSchema, getEncodingType());
    }

   protected:
    Client client{lookupUrl};

   private:
    std::string jsonSchema =
        R"({"type":"record","name":"cpx","fields":[{"name":"re","type":"double"},{"name":"im","type":"double"}]})";
};

TEST_P(KeyValueSchemaTest, testKeyValueSchema) {
    auto encodingType = getEncodingType();
    const std::string topicName =
        "testKeyValueSchema-" + std::string(strEncodingType(encodingType)) + std::to_string(time(nullptr));

    Producer producer;
    createProducer(topicName, producer);
    Consumer consumer;
    createConsumer(topicName, consumer);

    // Sending and receiving messages.
    std::string keyData = "{\"re\":2.1,\"im\":1.23}";
    std::string valueData = "{\"re\":2.1,\"im\":1.23}";
    KeyValue keyValue((std::string(keyData)), std::string(valueData));
    Message msg = MessageBuilder().setContent(keyValue).setProperty("x", "1").build();
    ASSERT_EQ(ResultOk, producer.send(msg));

    Message receiveMsg;
    consumer.receive(receiveMsg);
    KeyValue keyValueData = receiveMsg.getKeyValueData();

    if (encodingType == pulsar::KeyValueEncodingType::INLINE) {
        ASSERT_EQ(receiveMsg.getPartitionKey(), "");
        ASSERT_EQ(keyValueData.getKey(), keyData);
    } else {
        ASSERT_EQ(receiveMsg.getPartitionKey(), keyData);
        ASSERT_EQ(keyValueData.getKey(), "");
    }
    ASSERT_EQ(keyValueData.getValueAsString(), valueData);
}

TEST_F(KeyValueSchemaTest, testReceiveMixedKeyValueEncodings) {
    const std::string topicName = "testReceiveMixedKeyValueEncodings-" +
                                  std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
    const SchemaInfo inlineSchema(SchemaInfo{}, SchemaInfo{}, KeyValueEncodingType::INLINE);
    const SchemaInfo separatedSchema(SchemaInfo{}, SchemaInfo{}, KeyValueEncodingType::SEPARATED);
    ProducerConfiguration inlineProducerConf;
    inlineProducerConf.setSchema(inlineSchema).setBatchingEnabled(false);
    Producer inlineProducer;
    ASSERT_EQ(ResultOk, client.createProducer(topicName, inlineProducerConf, inlineProducer));
    ProducerConfiguration separatedProducerConf;
    separatedProducerConf.setSchema(separatedSchema).setBatchingEnabled(false);
    Producer separatedProducer;
    ASSERT_EQ(ResultOk, client.createProducer(topicName, separatedProducerConf, separatedProducer));

    ConsumerConfiguration conf;
    conf.setSchema(inlineSchema);
    conf.setBatchReceivePolicy(BatchReceivePolicy(3, -1, 100));
    Consumer singleConsumer;
    ASSERT_EQ(ResultOk, client.subscribe(topicName, "sub-single", conf, singleConsumer));
    Consumer batchConsumer;
    ASSERT_EQ(ResultOk, client.subscribe(topicName, "sub-batch", conf, batchConsumer));

    const std::vector<std::pair<KeyValueEncodingType, const char*>> inputs{
        {KeyValueEncodingType::INLINE, "A"},
        {KeyValueEncodingType::SEPARATED, "B"},
        {KeyValueEncodingType::INLINE, "C"}};
    std::vector<MessageId> messageIds;
    for (const auto& [encoding, key] : inputs) {
        auto msg = MessageBuilder().setContent(KeyValue(key, "v")).build();
        auto& producer = encoding == KeyValueEncodingType::INLINE ? inlineProducer : separatedProducer;
        ASSERT_EQ(ResultOk, producer.send(msg));
        messageIds.push_back(msg.getMessageId());
    }

    // Prefetch all messages so batchReceive must stop at the invalid message in the queue.
    const auto batchImpl = PulsarFriend::getConsumerImplPtr(batchConsumer);
    ASSERT_TRUE(waitUntil(std::chrono::seconds(5),
                          [&] { return batchImpl->getNumOfPrefetchedMessages() == inputs.size(); }));

    // 1. Subscribe two INLINE consumers to the same topic on separate subscriptions.
    // 2. Publish three messages in order: A (INLINE), B (SEPARATED), C (INLINE).
    // 3. Verify that receive() and batchReceive() both deliver A, report ResultInvalidMessage
    //    for B, and then deliver C. The batch for B must be empty.
    for (size_t i = 0; i < inputs.size(); ++i) {
        SCOPED_TRACE(i);
        Message single;
        Messages batch;
        const auto expected = i == 1 ? ResultInvalidMessage : ResultOk;
        ASSERT_EQ(expected, singleConsumer.receive(single, 1000));
        EXPECT_EQ(messageIds[i], single.getMessageId());
        ASSERT_EQ(expected, batchConsumer.batchReceive(batch));
        if (expected == ResultInvalidMessage) {
            EXPECT_TRUE(batch.empty());
            continue;
        }
        ASSERT_EQ(1u, batch.size());
        EXPECT_EQ(single.getMessageId(), batch.front().getMessageId());
        for (const auto& msg : {single, batch.front()}) {
            EXPECT_EQ(inputs[i].second, msg.getKeyValueData().getKey());
            EXPECT_EQ("v", msg.getKeyValueData().getValueAsString());
        }
    }
    for (auto* consumer : {&singleConsumer, &batchConsumer}) {
        EXPECT_TRUE(PulsarFriend::getConsumerStatsPtr(*consumer)->getTotalAckedMsgMap().empty());
        EXPECT_EQ(ResultOk, consumer->close());
    }
}

INSTANTIATE_TEST_SUITE_P(Pulsar, KeyValueSchemaTest,
                         ::testing::Values(KeyValueEncodingType::INLINE, KeyValueEncodingType::SEPARATED));
