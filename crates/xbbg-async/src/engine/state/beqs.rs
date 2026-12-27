//! Bloomberg Equity Screening (`BeqsRequest`) state: one row per screened security.
//!
//! ```text
//! BeqsResponse {
//!   data {
//!     securityData[] {
//!       security
//!       fieldData { <one element per screen column, named by its display title> }
//!       securityError?, fieldExceptions?, eidData?
//!     }
//!     fieldDisplayUnits { ... }
//!   }
//!   responseError?
//! }
//! ```
//!
//! Output: `ticker` (renamed by the engine's key-column setting), then one column per screen
//! column in the order the columns first appear, typed from their first non-null value.
//!
//! - Each `securityData` entry of every partial and final response is one row, so the indices
//!   Bloomberg restarts in each partial response do not matter, and a security whose screen
//!   columns are all empty is a row of nulls rather than missing.
//! - `securityError`, `fieldExceptions` and `eidData` go to the same `xbbg.*` metadata as
//!   reference data. A security with a `securityError` has no row unless
//!   `include_security_errors` is set, in which case its row has null screen columns.
//! - A value that does not fit its column's type, and an array or nested value in a screen
//!   column, are null and counted in `xbbg.type_misses`.
//! - When one security repeats a column title, the first value is kept; a screen column titled
//!   `ticker` would collide with the key column and is skipped.
//! - A `responseError`, or a `securityData` that is not an array, fails the request.

use std::collections::HashSet;

use arrow_array::RecordBatch;
use tokio::sync::oneshot;
use xbbg_core::{BlpError, DataType, Message, Name, Value};
use xbbg_log::debug;

use super::typed_builder::ColumnSet;
use super::value_utils::{
    ResponseMetadata, SecurityElements, get_value_with_datatype, top_level_response_error,
};

const SERVICE: &str = "//blp/refdata";
const OPERATION: &str = "BeqsRequest";
/// The key column before the engine applies its key-column setting.
const KEY_COLUMN: &str = "ticker";

/// State for a `BeqsRequest` producing one row per security.
pub struct BeqsState {
    columns: ColumnSet,
    response_meta: ResponseMetadata,
    include_security_errors: bool,
    data: Name,
    security_data: Name,
    /// The first error found in a partial response; reported by [`BeqsState::finish`].
    error: Option<BlpError>,
    /// Reply channel.
    pub reply: oneshot::Sender<Result<RecordBatch, BlpError>>,
}

impl BeqsState {
    /// Create a new BEQS state.
    pub fn new(
        include_security_errors: bool,
        reply: oneshot::Sender<Result<RecordBatch, BlpError>>,
    ) -> Self {
        Self {
            columns: ColumnSet::new(),
            response_meta: ResponseMetadata::default(),
            include_security_errors,
            data: Name::get_or_intern("data"),
            security_data: Name::get_or_intern("securityData"),
            error: None,
            reply,
        }
    }

    /// Process a PARTIAL_RESPONSE message.
    pub fn on_partial(&mut self, msg: &Message) {
        if self.error.is_some() {
            return;
        }
        if let Some(error) = top_level_response_error(msg, SERVICE, OPERATION) {
            self.error = Some(error);
            return;
        }
        if let Err(error) = self.process_message(msg) {
            self.error = Some(error);
        }
    }

    /// Process the final RESPONSE message and send the result via the reply channel.
    pub fn finish(mut self, msg: &Message) {
        self.on_partial(msg);
        let result = match self.error.take() {
            Some(error) => Err(error),
            None => self.build(),
        };
        if let Ok(batch) = &result {
            debug!(
                rows = batch.num_rows(),
                cols = batch.num_columns(),
                "beqs finish"
            );
        }
        let _ = self.reply.send(result);
    }

    fn process_message(&mut self, msg: &Message) -> Result<(), BlpError> {
        let root = msg.elements();
        let Some(data) = root.get(&self.data) else {
            return Ok(());
        };
        let Some(securities) = data.get(&self.security_data) else {
            return Ok(());
        };
        if securities.datatype() != DataType::Sequence || !securities.is_array() {
            return Err(malformed("data.securityData is not an array of securities"));
        }
        let key = self.columns.slot(KEY_COLUMN);
        for entry in securities.values() {
            let security = SecurityElements::scan(&entry);
            let ticker = security.ticker();
            let diagnostics = self.response_meta.record_security(ticker, &security);
            if diagnostics.security_error.is_some() {
                if self.include_security_errors {
                    self.columns.append_str_slot(key, ticker);
                    self.columns.end_row();
                }
                continue;
            }
            self.columns.append_str_slot(key, ticker);
            if let Some(fields) = security.field_data() {
                let mut seen = HashSet::new();
                for field in fields.children() {
                    let name = field.name_str();
                    if name == KEY_COLUMN || !seen.insert(name) {
                        continue;
                    }
                    let slot = self.columns.slot(name);
                    let datatype = field.datatype();
                    if field.is_array() || matches!(datatype, DataType::Sequence | DataType::Choice)
                    {
                        self.response_meta.record_type_miss(name);
                        self.columns.append_null_slot(slot);
                        continue;
                    }
                    match get_value_with_datatype(&field, datatype) {
                        Some(Value::Null) | None => self.columns.append_null_slot(slot),
                        Some(value) => self.columns.append_slot(slot, value),
                    }
                }
            }
            self.columns.end_row();
        }
        Ok(())
    }

    fn build(&mut self) -> Result<RecordBatch, BlpError> {
        let columns = std::mem::take(&mut self.columns);
        let response_meta = std::mem::take(&mut self.response_meta);
        // An empty screen still has its key column.
        columns
            .finish_with_order(&[KEY_COLUMN])
            .map(|batch| response_meta.attach(batch))
    }
}

fn malformed(detail: &str) -> BlpError {
    BlpError::RequestFailure {
        service: SERVICE.to_string(),
        operation: Some(OPERATION.to_string()),
        cid: None,
        label: Some(format!("malformed BeqsResponse: {detail}")),
        request_id: None,
        bloomberg_request_ids: Vec::new(),
        source: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::state::value_utils::{
        METADATA_KEY_SECURITY_ERRORS, METADATA_KEY_TYPE_MISSES,
    };
    use arrow_array::{Array, Float64Array, StringArray};
    use serde_json::{Value as Json, json};
    use xbbg_core::EventType;
    use xbbg_core::test_support::TestEvent;

    /// A `BeqsResponse` schema with typed screen columns, an array column, and a `securityData`
    /// that is an array (or, for `malformed`, a single sequence).
    fn schema(malformed: bool) -> String {
        let occurs = if malformed {
            ""
        } else {
            r#" maxOccurs="unbounded""#
        };
        format!(
            r#"<ServiceDefinition name="xbbg.test.beqs" version="1.0.0.0">
            <service name="//xbbg/test/beqs" version="1.0.0.0">
                <event name="BeqsResponse" eventType="Response"/>
            </service>
            <schema>
                <sequenceType name="Response">
                    <element name="data" type="Data" minOccurs="0"/>
                    <element name="responseError" type="ErrorInfo" minOccurs="0"/>
                </sequenceType>
                <sequenceType name="Data">
                    <element name="securityData" type="SecurityData"{occurs} minOccurs="0"/>
                    <element name="fieldDisplayUnits" type="Units" minOccurs="0"/>
                </sequenceType>
                <sequenceType name="SecurityData">
                    <element name="security" type="String"/>
                    <element name="fieldData" type="FieldData" minOccurs="0"/>
                    <element name="securityError" type="ErrorInfo" minOccurs="0"/>
                </sequenceType>
                <sequenceType name="FieldData">
                    <element name="Parse Des" type="String" minOccurs="0"/>
                    <element name="FIGI" type="String" minOccurs="0"/>
                    <element name="Market Cap" type="Float64" minOccurs="0"/>
                    <element name="Members" type="String" minOccurs="0" maxOccurs="unbounded"/>
                </sequenceType>
                <sequenceType name="Units">
                    <element name="Market Cap" type="String" minOccurs="0"/>
                </sequenceType>
                <sequenceType name="ErrorInfo">
                    <element name="category" type="String"/>
                    <element name="code" type="Int32"/>
                    <element name="subcategory" type="String"/>
                    <element name="message" type="String"/>
                </sequenceType>
            </schema>
        </ServiceDefinition>"#
        )
    }

    fn event(kind: EventType, payload: Json) -> TestEvent {
        event_with(&schema(false), kind, payload)
    }

    fn event_with(schema: &str, kind: EventType, payload: Json) -> TestEvent {
        TestEvent::with_schema(schema, kind, "BeqsResponse", &[], |formatter| {
            formatter.json(&payload.to_string());
        })
    }

    fn screen(securities: Json) -> Json {
        json!({"data": {"securityData": securities, "fieldDisplayUnits": {"Market Cap": "AUD"}}})
    }

    fn security(ticker: &str, figi: &str, market_cap: f64) -> Json {
        json!({"security": ticker, "fieldData": {
            "Parse Des": format!("{ticker} Equity"), "FIGI": figi, "Market Cap": market_cap
        }})
    }

    fn run(events: &[TestEvent], include_security_errors: bool) -> Result<RecordBatch, BlpError> {
        let (reply, mut result) = oneshot::channel();
        let mut state = BeqsState::new(include_security_errors, reply);
        let (last, partials) = events.split_last().expect("at least one message");
        for partial in partials {
            state.on_partial(&partial.event().messages().next().unwrap());
        }
        state.finish(&last.event().messages().next().unwrap());
        result.try_recv().unwrap()
    }

    fn strings(batch: &RecordBatch, column: &str) -> Vec<Option<String>> {
        let array = batch
            .column_by_name(column)
            .unwrap_or_else(|| panic!("column {column}"))
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        (0..array.len())
            .map(|i| (!array.is_null(i)).then(|| array.value(i).to_owned()))
            .collect()
    }

    fn names(batch: &RecordBatch) -> Vec<String> {
        batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }

    #[test]
    fn one_row_per_security_with_typed_screen_columns() {
        let batch = run(
            &[event(
                EventType::Response,
                screen(json!([
                    security("SYNA AU", "SYNTHFIGI0001", 1.5e9),
                    security("SYNB AU", "SYNTHFIGI0002", 2.5e9),
                ])),
            )],
            false,
        )
        .unwrap();
        // Columns follow the message's element order; the synthetic JSON writes keys sorted.
        assert_eq!(names(&batch), ["ticker", "FIGI", "Market Cap", "Parse Des"]);
        assert_eq!(
            strings(&batch, "ticker"),
            [Some("SYNA AU".into()), Some("SYNB AU".into())]
        );
        assert_eq!(
            strings(&batch, "FIGI"),
            [Some("SYNTHFIGI0001".into()), Some("SYNTHFIGI0002".into())]
        );
        let caps = batch
            .column_by_name("Market Cap")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("numeric screen columns stay numeric");
        assert_eq!(caps.values(), &[1.5e9, 2.5e9]);
    }

    #[test]
    fn partial_responses_append_rows_although_indices_restart() {
        let batch = run(
            &[
                event(
                    EventType::PartialResponse,
                    screen(json!([security("SYNA AU", "SYNTHFIGI0001", 1.0)])),
                ),
                event(
                    EventType::Response,
                    screen(json!([security("SYNB AU", "SYNTHFIGI0002", 2.0)])),
                ),
            ],
            false,
        )
        .unwrap();
        assert_eq!(
            strings(&batch, "ticker"),
            [Some("SYNA AU".into()), Some("SYNB AU".into())]
        );
        assert_eq!(
            strings(&batch, "FIGI"),
            [Some("SYNTHFIGI0001".into()), Some("SYNTHFIGI0002".into())]
        );
    }

    #[test]
    fn a_security_with_no_screen_values_is_a_row_of_nulls() {
        let batch = run(
            &[event(
                EventType::Response,
                screen(json!([
                    security("SYNA AU", "SYNTHFIGI0001", 1.0),
                    {"security": "SYNEMPTY AU", "fieldData": {}},
                    {"security": "SYNNONE AU"},
                ])),
            )],
            false,
        )
        .unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(
            strings(&batch, "FIGI"),
            [Some("SYNTHFIGI0001".into()), None, None]
        );
    }

    #[test]
    fn security_errors_are_metadata_and_rows_only_on_request() {
        let refused = json!({"security": "SYNBAD AU", "securityError": {
            "category": "BAD_SEC", "code": -1, "subcategory": "SYNTHETIC", "message": "Synthetic"
        }});
        let response = || {
            event(
                EventType::Response,
                screen(json!([security("SYNA AU", "SYNTHFIGI0001", 1.0), refused])),
            )
        };

        let batch = run(&[response()], false).unwrap();
        assert_eq!(strings(&batch, "ticker"), [Some("SYNA AU".into())]);
        let errors = batch.schema().metadata()[METADATA_KEY_SECURITY_ERRORS].clone();
        assert!(
            errors.contains("SYNBAD AU") && errors.contains("BAD_SEC"),
            "{errors}"
        );

        let batch = run(&[response()], true).unwrap();
        assert_eq!(
            strings(&batch, "ticker"),
            [Some("SYNA AU".into()), Some("SYNBAD AU".into())]
        );
        assert_eq!(
            strings(&batch, "FIGI"),
            [Some("SYNTHFIGI0001".into()), None]
        );
    }

    #[test]
    fn array_screen_values_are_null_and_counted_as_type_misses() {
        let batch = run(
            &[event(
                EventType::Response,
                screen(json!([{"security": "SYNA AU", "fieldData": {
                    "FIGI": "SYNTHFIGI0001", "Members": ["SYN1", "SYN2"]
                }}])),
            )],
            false,
        )
        .unwrap();
        assert_eq!(strings(&batch, "Members"), [None]);
        let misses = batch.schema().metadata()[METADATA_KEY_TYPE_MISSES].clone();
        assert!(misses.contains("Members"), "{misses}");
    }

    #[test]
    fn an_empty_screen_keeps_its_key_column() {
        let batch = run(&[event(EventType::Response, screen(json!([])))], false).unwrap();
        assert_eq!(batch.num_rows(), 0);
        assert_eq!(names(&batch), ["ticker"]);
    }

    #[test]
    fn response_errors_and_malformed_security_data_fail_the_request() {
        let error = json!({"responseError": {
            "category": "BAD_ARGS", "code": 1, "subcategory": "SYNTHETIC", "message": "No such screen"
        }});
        for events in [
            vec![event(EventType::Response, error.clone())],
            vec![
                event(EventType::PartialResponse, error.clone()),
                event(
                    EventType::Response,
                    screen(json!([security("SYNA AU", "SYNTHFIGI0001", 1.0)])),
                ),
            ],
        ] {
            let failure = run(&events, false).unwrap_err().to_string();
            assert!(failure.contains("request failed"), "{failure}");
        }

        let malformed = event_with(
            &schema(true),
            EventType::Response,
            json!({"data": {"securityData": security("SYNA AU", "SYNTHFIGI0001", 1.0)}}),
        );
        match run(&[malformed], false) {
            Err(BlpError::RequestFailure { label, .. }) => {
                assert!(label.unwrap().contains("not an array"));
            }
            other => panic!("expected a malformed-response failure, got {other:?}"),
        }
    }
}
