//! Per-tab network request mocking and URL blocking actions for `NetworkTool`.

use browse_core::{NetworkAbortReason, NetworkMockAction, NetworkMockRule, ToolContext, ToolOutput};
use serde_json::{Value, json};

use crate::{UserError, arg_int, arg_str, bail_user, json_output, target_tab};

/// Maximum response body size for a single mock rule (1 MiB).
pub(crate) const MAX_MOCK_BODY_BYTES: usize = 1_048_576;

pub(crate) async fn mock(ctx: &ToolContext, args: &Value) -> anyhow::Result<ToolOutput> {
    let tab = target_tab(args)?;
    let url_pattern = arg_str(args, "urlPattern")?
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(|| anyhow::Error::new(UserError("urlPattern is required and cannot be empty".into())))?
        .to_string();

    let method = match arg_str(args, "method")? {
        None => None,
        Some(text) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                bail_user!("method must be a non-empty string");
            }
            Some(trimmed.to_ascii_uppercase())
        }
    };

    let resource_types = match args.get("resourceTypes") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| {
                item.as_str()
                    .filter(|text| !text.trim().is_empty())
                    .map(str::to_string)
                    .ok_or_else(|| anyhow::Error::new(UserError("resourceTypes must be non-empty strings".into())))
            })
            .collect::<anyhow::Result<Vec<_>>>()?,
        Some(_) => bail_user!("resourceTypes must be an array of strings"),
    };

    let abort_reason = match args.get("abort") {
        None | Some(Value::Null) | Some(Value::Bool(false)) => None,
        Some(Value::Bool(true)) => Some(NetworkAbortReason::Failed),
        Some(Value::String(text)) => Some(
            text.parse::<NetworkAbortReason>()
                .map_err(|msg| anyhow::Error::new(UserError(msg)))?,
        ),
        Some(_) => bail_user!("abort must be a boolean or error reason string"),
    };

    let has_fulfill_arg = ["status", "headers", "contentType", "body"]
        .iter()
        .any(|key| args.get(*key).is_some_and(|v| !v.is_null()));
    if abort_reason.is_some() && has_fulfill_arg {
        bail_user!("abort cannot be combined with status, headers, contentType, or body");
    }

    let action = if let Some(reason) = abort_reason {
        NetworkMockAction::Abort { reason }
    } else {
        let status = arg_int(args, "status", 100, 599)?.unwrap_or(200) as u16;
        let mut headers = Vec::new();
        match args.get("headers") {
            None | Some(Value::Null) => {}
            Some(Value::Object(map)) => {
                for (name, value) in map {
                    let Some(text) = value.as_str() else {
                        bail_user!("headers.{name} must be a string");
                    };
                    headers.push((name.clone(), text.to_string()));
                }
            }
            Some(_) => bail_user!("headers must be an object mapping header names to strings"),
        }
        if let Some(content_type) = arg_str(args, "contentType")?
            && !content_type.trim().is_empty()
            && !headers.iter().any(|(name, _)| name.eq_ignore_ascii_case("content-type"))
        {
            headers.push(("Content-Type".to_string(), content_type.to_string()));
        }
        let body = match arg_str(args, "body")? {
            None => Vec::new(),
            Some(text) => {
                if text.len() > MAX_MOCK_BODY_BYTES {
                    bail_user!("body is {} bytes, exceeding the 1 MB limit", text.len());
                }
                text.as_bytes().to_vec()
            }
        };
        NetworkMockAction::Fulfill { status, headers, body }
    };

    let driver = ctx.browser.tab_driver(tab).await?;
    let info = driver
        .add_network_mock(NetworkMockRule {
            id: String::new(),
            url_pattern,
            method,
            resource_types,
            action,
        })
        .await?;
    json_output(&info)
}

pub(crate) async fn unmock(ctx: &ToolContext, args: &Value) -> anyhow::Result<ToolOutput> {
    let tab = target_tab(args)?;
    let id = arg_str(args, "id")?;
    if matches!(id, Some(text) if text.trim().is_empty()) {
        bail_user!("id cannot be empty");
    }
    let url_pattern = arg_str(args, "urlPattern")?;
    if matches!(url_pattern, Some(text) if text.trim().is_empty()) {
        bail_user!("urlPattern cannot be empty");
    }
    if id.is_some() && url_pattern.is_some() {
        bail_user!("pass either id or urlPattern, not both");
    }
    let driver = ctx.browser.tab_driver(tab).await?;
    let removed = driver.remove_network_mock(id, url_pattern).await?;
    let remaining = driver.list_network_mocks().await?.len();
    json_output(&json!({ "removed": removed, "remaining": remaining }))
}

pub(crate) async fn mocks(ctx: &ToolContext, args: &Value) -> anyhow::Result<ToolOutput> {
    let tab = target_tab(args)?;
    let driver = ctx.browser.tab_driver(tab).await?;
    let mocks = driver.list_network_mocks().await?;
    json_output(&json!({ "mocks": mocks }))
}
