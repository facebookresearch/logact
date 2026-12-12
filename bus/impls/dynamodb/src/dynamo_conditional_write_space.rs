/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::num::NonZeroU64;

use agentbus_api::ConditionalWriteError;
use agentbus_api::ConditionalWriteResult;
use agentbus_api::ConditionalWriteSpace;
use agentbus_api::FenceVersion;
use agentbus_api::FencedConditionalWriteSpace;
use agentbus_api::FencedWriteOutcome;
use agentbus_api::Version;
use agentbus_api::VersionedValue;
use agentbus_api::WriteFence;
use anyhow::Context;
use anyhow::Error as AnyhowError;
use anyhow::Result;
use anyhow::anyhow;
use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
use aws_sdk_dynamodb::primitives::Blob;
use aws_sdk_dynamodb::types::AttributeValue;
use aws_sdk_dynamodb::types::ConditionCheck;
use aws_sdk_dynamodb::types::KeySchemaElement;
use aws_sdk_dynamodb::types::KeyType;
use aws_sdk_dynamodb::types::Put;
use aws_sdk_dynamodb::types::TransactWriteItem;
use bytes::Bytes;

const SPACE_ID_COLUMN: &str = "space_id";
const ADDRESS_COLUMN: &str = "address";
const VAL_COLUMN: &str = "val";
const VER_COLUMN: &str = "ver";
/// The fence slot's sort key: outside the unsigned address range, so reads by
/// address never reach it and `tail`, which queries from address 0, skips it.
const FENCE_SORT_KEY: &str = "-1";

/// A ConditionalWriteSpace backed by DynamoDB.
#[derive(Clone)]
pub struct DynamoConditionalWriteSpace {
    client: aws_sdk_dynamodb::Client,
    table_name: String,
    window_size: NonZeroU64,
}

impl DynamoConditionalWriteSpace {
    pub async fn new(
        client: aws_sdk_dynamodb::Client,
        table_name: String,
        window_size: NonZeroU64,
    ) -> Result<Self> {
        let output = client
            .describe_table()
            .table_name(&table_name)
            .send()
            .await
            .context("failed to describe table")?;

        let table = output.table.context("missing table description")?;
        let key_schema = table.key_schema();

        let has_hash = key_schema.iter().any(|k: &KeySchemaElement| {
            k.attribute_name() == SPACE_ID_COLUMN && k.key_type() == &KeyType::Hash
        });
        let has_range = key_schema.iter().any(|k: &KeySchemaElement| {
            k.attribute_name() == ADDRESS_COLUMN && k.key_type() == &KeyType::Range
        });
        anyhow::ensure!(
            has_hash && has_range,
            "table '{}' must have partition key '{}' (S, HASH) and sort key '{}' (N, RANGE)",
            table_name,
            SPACE_ID_COLUMN,
            ADDRESS_COLUMN,
        );

        Ok(Self {
            client,
            table_name,
            window_size,
        })
    }
}

fn version_from_u64(n: u64) -> Version {
    Version(Bytes::copy_from_slice(&n.to_be_bytes()))
}

fn try_version_to_u64(v: &Version) -> Option<u64> {
    let bytes: [u8; 8] = v.0[..].try_into().ok()?;
    Some(u64::from_be_bytes(bytes))
}

impl ConditionalWriteSpace for DynamoConditionalWriteSpace {
    fn window_size(&self) -> NonZeroU64 {
        self.window_size
    }

    async fn tail(&self, space_id: &str) -> ConditionalWriteResult<u64> {
        let window_size = self.window_size.get();

        let result = self
            .client
            .query()
            .table_name(&self.table_name)
            .key_condition_expression(format!(
                "{SPACE_ID_COLUMN} = :sid AND {ADDRESS_COLUMN} >= :first"
            ))
            .expression_attribute_values(":sid", AttributeValue::S(space_id.to_string()))
            .expression_attribute_values(":first", AttributeValue::N("0".to_owned()))
            .projection_expression(ADDRESS_COLUMN)
            .scan_index_forward(false)
            .consistent_read(true)
            .limit(i32::try_from(window_size).unwrap_or(i32::MAX))
            .send()
            .await
            .map_err(|e| {
                ConditionalWriteError::BackendUnavailable(e.into_service_error().into())
            })?;

        let written: std::collections::HashSet<u64> = result
            .items()
            .iter()
            .filter_map(|item| {
                item.get(ADDRESS_COLUMN).and_then(|v| match v {
                    AttributeValue::N(n) => n.parse().ok(),
                    _ => None,
                })
            })
            .collect();

        let Some(&max_addr) = written.iter().max() else {
            return Ok(0);
        };
        let end = max_addr + 1;

        let window_start = end.saturating_sub(window_size);
        Ok((window_start..end)
            .find(|addr| !written.contains(addr))
            .unwrap_or(end))
    }

    async fn write(
        &mut self,
        space_id: &str,
        address: u64,
        expected_version: Option<Version>,
        value: Bytes,
    ) -> ConditionalWriteResult<Option<Version>> {
        self.put_entry(space_id, address.to_string(), expected_version, value)
            .await
    }

    async fn read(
        &self,
        space_id: &str,
        address: u64,
    ) -> ConditionalWriteResult<Option<VersionedValue>> {
        self.get_entry(space_id, address.to_string()).await
    }
}

impl DynamoConditionalWriteSpace {
    async fn put_entry(
        &self,
        space_id: &str,
        sort_key: String,
        expected_version: Option<Version>,
        value: Bytes,
    ) -> ConditionalWriteResult<Option<Version>> {
        let Some((new_version, condition_expr, condition_val)) = write_condition(expected_version)
        else {
            return Ok(None);
        };

        // TODO: Handle values exceeding the DynamoDB 400KB item size limit.
        let mut req = self
            .client
            .put_item()
            .table_name(&self.table_name)
            .item(SPACE_ID_COLUMN, AttributeValue::S(space_id.to_string()))
            .item(ADDRESS_COLUMN, AttributeValue::N(sort_key))
            .item(VER_COLUMN, AttributeValue::N(new_version.to_string()))
            .item(VAL_COLUMN, AttributeValue::B(Blob::new(value)))
            .condition_expression(condition_expr)
            .expression_attribute_names("#ver", VER_COLUMN);

        if let Some(ver_str) = condition_val {
            req = req.expression_attribute_values(":expected_ver", AttributeValue::N(ver_str));
        }

        match req.send().await {
            Ok(_) => Ok(Some(version_from_u64(new_version))),
            Err(err) => {
                let service_err = err.into_service_error();
                if service_err.is_conditional_check_failed_exception() {
                    Ok(None)
                } else {
                    Err(ConditionalWriteError::BackendUnavailable(AnyhowError::new(
                        service_err,
                    )))
                }
            }
        }
    }

    async fn get_entry(
        &self,
        space_id: &str,
        sort_key: String,
    ) -> ConditionalWriteResult<Option<VersionedValue>> {
        let result = self
            .client
            .get_item()
            .table_name(&self.table_name)
            .key(SPACE_ID_COLUMN, AttributeValue::S(space_id.to_string()))
            .key(ADDRESS_COLUMN, AttributeValue::N(sort_key))
            .consistent_read(true)
            .send()
            .await
            .map_err(|e| {
                ConditionalWriteError::BackendUnavailable(AnyhowError::new(e.into_service_error()))
            })?;

        let Some(item) = result.item() else {
            return Ok(None);
        };

        let version = match item.get(VER_COLUMN) {
            Some(AttributeValue::N(n)) => {
                let v = n
                    .parse::<u64>()
                    .map_err(|e| ConditionalWriteError::BackendUnavailable(AnyhowError::new(e)))?;
                version_from_u64(v)
            }
            _ => return Ok(None),
        };

        let value = match item.get(VAL_COLUMN) {
            Some(AttributeValue::B(blob)) => Bytes::copy_from_slice(blob.as_ref()),
            _ => return Ok(None),
        };

        Ok(Some(VersionedValue { version, value }))
    }
}

impl FencedConditionalWriteSpace for DynamoConditionalWriteSpace {
    async fn read_fence(&self, space_id: &str) -> ConditionalWriteResult<Option<WriteFence>> {
        Ok(self
            .get_entry(space_id, FENCE_SORT_KEY.to_owned())
            .await?
            .map(|VersionedValue { version, value }| WriteFence {
                version: FenceVersion(version),
                value,
            }))
    }

    async fn write_fence(
        &mut self,
        space_id: &str,
        expected_version: Option<FenceVersion>,
        value: Bytes,
    ) -> ConditionalWriteResult<Option<WriteFence>> {
        Ok(self
            .put_entry(
                space_id,
                FENCE_SORT_KEY.to_owned(),
                expected_version.map(|version| version.0),
                value.clone(),
            )
            .await?
            .map(|version| WriteFence {
                version: FenceVersion(version),
                value,
            }))
    }

    async fn write_fenced(
        &mut self,
        space_id: &str,
        address: u64,
        expected_version: Option<Version>,
        value: Bytes,
        fence_version: &FenceVersion,
    ) -> ConditionalWriteResult<FencedWriteOutcome> {
        let FenceVersion(version) = fence_version;
        let fence_version = try_version_to_u64(version).ok_or_else(|| {
            ConditionalWriteError::InternalError(anyhow!(
                "invalid fence version: expected 8 bytes, got {}",
                version.0.len()
            ))
        })?;
        let Some((new_version, condition_expr, condition_val)) =
            write_condition(expected_version.clone())
        else {
            return Err(ConditionalWriteError::InternalError(anyhow!(
                "invalid expected version: {expected_version:?}"
            )));
        };
        let check = ConditionCheck::builder()
            .table_name(&self.table_name)
            .key(SPACE_ID_COLUMN, AttributeValue::S(space_id.to_owned()))
            .key(ADDRESS_COLUMN, AttributeValue::N(FENCE_SORT_KEY.to_owned()))
            .condition_expression("#ver = :ver")
            .expression_attribute_names("#ver", VER_COLUMN)
            .expression_attribute_values(":ver", AttributeValue::N(fence_version.to_string()))
            .build()
            .map_err(|error| ConditionalWriteError::InternalError(error.into()))?;
        let mut put = Put::builder()
            .table_name(&self.table_name)
            .item(SPACE_ID_COLUMN, AttributeValue::S(space_id.to_owned()))
            .item(ADDRESS_COLUMN, AttributeValue::N(address.to_string()))
            .item(VER_COLUMN, AttributeValue::N(new_version.to_string()))
            .item(VAL_COLUMN, AttributeValue::B(Blob::new(value)))
            .condition_expression(condition_expr)
            .expression_attribute_names("#ver", VER_COLUMN);
        if let Some(ver_str) = condition_val {
            put = put.expression_attribute_values(":expected_ver", AttributeValue::N(ver_str));
        }
        let put = put
            .build()
            .map_err(|error| ConditionalWriteError::InternalError(error.into()))?;
        let result = self
            .client
            .transact_write_items()
            .transact_items(TransactWriteItem::builder().condition_check(check).build())
            .transact_items(TransactWriteItem::builder().put(put).build())
            .send()
            .await;
        match result {
            Ok(_) => Ok(FencedWriteOutcome::Written(version_from_u64(new_version))),
            Err(error) => {
                let error = error.into_service_error();
                if let Some(outcome) = fenced_rejection(&error) {
                    return Ok(outcome);
                }
                if cancelled_with(&error, "TransactionConflict") {
                    return Err(ConditionalWriteError::TransactionConflict(error.into()));
                }
                Err(ConditionalWriteError::BackendUnavailable(error.into()))
            }
        }
    }
}

/// The version a write with `expected_version` stores, its condition
/// expression, and the `:expected_ver` value that expression checks. `None` if
/// `expected_version` is not a valid version.
fn write_condition(
    expected_version: Option<Version>,
) -> Option<(u64, &'static str, Option<String>)> {
    let Some(expected) = expected_version else {
        return Some((0, "attribute_not_exists(#ver)", None));
    };
    let current = try_version_to_u64(&expected)?;
    Some((
        current + 1,
        "#ver = :expected_ver",
        Some(current.to_string()),
    ))
}

/// The outcome of a fenced write whose transaction DynamoDB cancelled because
/// a condition failed, or `None` for any other error. DynamoDB gives one
/// cancellation reason per transaction item, in order: the fence check, then
/// the address put. An item that passed has the code `None`, and the outcome
/// is `AddressConflict` only if the fence check passed.
fn fenced_rejection(error: &TransactWriteItemsError) -> Option<FencedWriteOutcome> {
    let TransactWriteItemsError::TransactionCanceledException(cancelled) = error else {
        return None;
    };
    let mut codes = cancelled
        .cancellation_reasons()
        .iter()
        .map(|reason| reason.code());
    match (codes.next().flatten(), codes.next().flatten()) {
        (Some("ConditionalCheckFailed"), _) => Some(FencedWriteOutcome::FenceMismatch),
        (Some("None"), Some("ConditionalCheckFailed")) => Some(FencedWriteOutcome::AddressConflict),
        _ => None,
    }
}

/// Whether DynamoDB cancelled the transaction for `code`.
fn cancelled_with(error: &TransactWriteItemsError, code: &str) -> bool {
    matches!(
        error,
        TransactWriteItemsError::TransactionCanceledException(cancelled)
            if cancelled.cancellation_reasons().iter().any(|reason| reason.code() == Some(code))
    )
}

#[cfg(test)]
mod tests {
    use aws_sdk_dynamodb::operation::describe_table::DescribeTableOutput;
    use aws_sdk_dynamodb::types::CancellationReason;
    use aws_sdk_dynamodb::types::KeySchemaElement;
    use aws_sdk_dynamodb::types::KeyType;
    use aws_sdk_dynamodb::types::TableDescription;
    use aws_sdk_dynamodb::types::error::TransactionCanceledException;
    use aws_smithy_mocks::MockResponseInterceptor;
    use aws_smithy_mocks::Rule;
    use aws_smithy_mocks::RuleMode;
    use aws_smithy_mocks::create_mock_http_client;
    use aws_smithy_mocks::mock;

    use super::*;

    fn mock_client(rules: &[&Rule]) -> aws_sdk_dynamodb::Client {
        let mut interceptor = MockResponseInterceptor::new().rule_mode(RuleMode::Sequential);
        for rule in rules {
            interceptor = interceptor.with_rule(rule);
        }
        aws_sdk_dynamodb::Client::from_conf(
            aws_sdk_dynamodb::Config::builder()
                .region(aws_sdk_dynamodb::config::Region::from_static("us-east-1"))
                .credentials_provider(aws_sdk_dynamodb::config::Credentials::new(
                    "test", "test", None, None, "test",
                ))
                .http_client(create_mock_http_client())
                .interceptor(interceptor)
                .behavior_version_latest()
                .build(),
        )
    }

    fn valid_table_description() -> TableDescription {
        TableDescription::builder()
            .key_schema(
                KeySchemaElement::builder()
                    .attribute_name(SPACE_ID_COLUMN)
                    .key_type(KeyType::Hash)
                    .build()
                    .unwrap(),
            )
            .key_schema(
                KeySchemaElement::builder()
                    .attribute_name(ADDRESS_COLUMN)
                    .key_type(KeyType::Range)
                    .build()
                    .unwrap(),
            )
            .build()
    }

    #[tokio::test]
    async fn test_new_accepts_valid_schema() {
        let rule = mock!(aws_sdk_dynamodb::Client::describe_table).then_output(|| {
            DescribeTableOutput::builder()
                .table(valid_table_description())
                .build()
        });
        let client = mock_client(&[&rule]);

        DynamoConditionalWriteSpace::new(client, "test-table".to_string(), NonZeroU64::MIN)
            .await
            .expect("valid schema should succeed");
    }

    #[tokio::test]
    async fn test_new_rejects_missing_sort_key() {
        let rule = mock!(aws_sdk_dynamodb::Client::describe_table).then_output(|| {
            DescribeTableOutput::builder()
                .table(
                    TableDescription::builder()
                        .key_schema(
                            KeySchemaElement::builder()
                                .attribute_name(SPACE_ID_COLUMN)
                                .key_type(KeyType::Hash)
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .build()
        });
        let client = mock_client(&[&rule]);

        let err =
            DynamoConditionalWriteSpace::new(client, "test-table".to_string(), NonZeroU64::MIN)
                .await
                .err()
                .expect("should fail with missing sort key");
        assert!(err.to_string().contains("must have partition key"));
    }

    #[tokio::test]
    async fn test_new_rejects_wrong_partition_key_name() {
        let rule = mock!(aws_sdk_dynamodb::Client::describe_table).then_output(|| {
            DescribeTableOutput::builder()
                .table(
                    TableDescription::builder()
                        .key_schema(
                            KeySchemaElement::builder()
                                .attribute_name("wrong_name")
                                .key_type(KeyType::Hash)
                                .build()
                                .unwrap(),
                        )
                        .key_schema(
                            KeySchemaElement::builder()
                                .attribute_name(ADDRESS_COLUMN)
                                .key_type(KeyType::Range)
                                .build()
                                .unwrap(),
                        )
                        .build(),
                )
                .build()
        });
        let client = mock_client(&[&rule]);

        let result =
            DynamoConditionalWriteSpace::new(client, "test-table".to_string(), NonZeroU64::MIN)
                .await;
        assert!(result.is_err(), "should fail with wrong partition key name");
    }

    #[tokio::test]
    async fn test_new_rejects_nonexistent_table() {
        let rule = mock!(aws_sdk_dynamodb::Client::describe_table).then_error(|| {
            aws_sdk_dynamodb::operation::describe_table::DescribeTableError::ResourceNotFoundException(
                aws_sdk_dynamodb::types::error::ResourceNotFoundException::builder()
                    .message("Table not found")
                    .build(),
            )
        });
        let client = mock_client(&[&rule]);

        let err =
            DynamoConditionalWriteSpace::new(client, "test-table".to_string(), NonZeroU64::MIN)
                .await
                .err()
                .expect("should fail with nonexistent table");
        assert!(err.to_string().contains("failed to describe table"));
    }

    #[test]
    fn fenced_rejection_names_the_failed_check() {
        let cancelled = |codes: &[&str]| {
            let reasons = codes
                .iter()
                .map(|code| CancellationReason::builder().code(*code).build());
            TransactWriteItemsError::TransactionCanceledException(
                TransactionCanceledException::builder()
                    .set_cancellation_reasons(Some(reasons.collect()))
                    .build(),
            )
        };
        let cases = [
            (
                ["ConditionalCheckFailed", "None"],
                Some(FencedWriteOutcome::FenceMismatch),
            ),
            (
                ["None", "ConditionalCheckFailed"],
                Some(FencedWriteOutcome::AddressConflict),
            ),
            (
                ["ConditionalCheckFailed", "ConditionalCheckFailed"],
                Some(FencedWriteOutcome::FenceMismatch),
            ),
            (["None", "TransactionConflict"], None),
            (["TransactionConflict", "ConditionalCheckFailed"], None),
        ];
        for (codes, expected) in cases {
            assert_eq!(fenced_rejection(&cancelled(&codes)), expected, "{codes:?}");
        }
    }
}
