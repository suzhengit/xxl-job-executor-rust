//! Wire format shared with xxl-job-admin 3.x (JSON, camelCase field names, same as the Java DTOs).

use serde::{Deserialize, Serialize};

/// `HANDLE_CODE_SUCCESS` in the Java executor.
pub const CODE_SUCCESS: i32 = 200;
/// `HANDLE_CODE_FAIL` in the Java executor.
pub const CODE_FAIL: i32 = 500;
/// `HANDLE_CODE_TIMEOUT` in the Java executor.
pub const CODE_TIMEOUT: i32 = 502;

/// `com.xxl.tool.response.Response`: `{"code":200,"msg":...,"data":...}`. Gson leaves out null fields, so do we.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiResponse<T> {
    pub code: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub msg: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<T>,
}

impl<T> ApiResponse<T> {
    pub fn success() -> Self {
        Self {
            code: CODE_SUCCESS,
            msg: None,
            data: None,
        }
    }
    pub fn success_msg(msg: impl Into<String>) -> Self {
        Self {
            code: CODE_SUCCESS,
            msg: Some(msg.into()),
            data: None,
        }
    }
    pub fn success_data(data: T) -> Self {
        Self {
            code: CODE_SUCCESS,
            msg: None,
            data: Some(data),
        }
    }
    pub fn fail(msg: impl Into<String>) -> Self {
        Self {
            code: CODE_FAIL,
            msg: Some(msg.into()),
            data: None,
        }
    }
    pub fn is_success(&self) -> bool {
        self.code == CODE_SUCCESS
    }
}

/// Body of `POST /trigger` (`TriggerRequest`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct TriggerRequest {
    pub job_id: i32,
    pub executor_handler: Option<String>,
    pub executor_params: Option<String>,
    pub executor_block_strategy: Option<String>,
    pub executor_timeout: i32,
    pub log_id: i64,
    pub log_date_time: i64,
    pub glue_type: Option<String>,
    pub glue_source: Option<String>,
    pub glue_updatetime: i64,
    pub broadcast_index: i32,
    pub broadcast_total: i32,
}

/// Body of `POST /idleBeat` and `POST /kill`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct JobIdRequest {
    pub job_id: i32,
}

/// Body of `POST /log`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct LogRequest {
    pub log_id: i64,
    pub log_date_time: i64,
    pub from_line_num: i32,
}

/// `data` of the `/log` response.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", default)]
pub struct LogData {
    pub from_line_num: i32,
    pub to_line_num: i32,
    pub log_content: String,
    pub is_end: bool,
}

/// One finished run, reported to `POST {admin}/api/callback`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", default)]
pub struct CallbackData {
    pub log_id: i64,
    pub log_date_time: i64,
    pub handle_code: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub handle_msg: Option<String>,
}

/// Body of `POST {admin}/api/callback` (3.x wraps the list in an object).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct CallbackRequest {
    pub callback_list: Vec<CallbackData>,
}

/// Body of `POST {admin}/api/registry` and `/api/registryRemove`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", default)]
pub struct RegistryRequest {
    pub registry_group: String,
    pub registry_key: String,
    pub registry_value: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trigger_request_from_admin_json() {
        let json = r#"{"jobId":1,"executorHandler":"demo","executorParams":"","executorBlockStrategy":"SERIAL_EXECUTION",
            "executorTimeout":0,"logId":221614,"logDateTime":1798596720000,"glueType":"BEAN","glueSource":"",
            "glueUpdatetime":1672382076000,"broadcastIndex":0,"broadcastTotal":1}"#;
        let r: TriggerRequest = serde_json::from_str(json).unwrap();
        assert_eq!(r.job_id, 1);
        assert_eq!(r.executor_handler.as_deref(), Some("demo"));
        assert_eq!(r.log_id, 221614);
        assert_eq!(r.broadcast_total, 1);
    }

    #[test]
    fn response_leaves_out_nulls() {
        let r: ApiResponse<String> = ApiResponse::success();
        assert_eq!(serde_json::to_string(&r).unwrap(), r#"{"code":200}"#);
        let d = ApiResponse::success_data(LogData {
            from_line_num: 1,
            to_line_num: 2,
            log_content: "a\n".into(),
            is_end: false,
        });
        assert_eq!(
            serde_json::to_string(&d).unwrap(),
            r#"{"code":200,"data":{"fromLineNum":1,"toLineNum":2,"logContent":"a\n","isEnd":false}}"#
        );
    }

    #[test]
    fn callback_request_shape() {
        let r = CallbackRequest {
            callback_list: vec![CallbackData {
                log_id: 1,
                log_date_time: 2,
                handle_code: 200,
                handle_msg: None,
            }],
        };
        assert_eq!(
            serde_json::to_string(&r).unwrap(),
            r#"{"callbackList":[{"logId":1,"logDateTime":2,"handleCode":200}]}"#
        );
    }
}
