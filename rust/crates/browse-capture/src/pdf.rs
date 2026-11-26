//! `pdf`: export a tab to a PDF file using the driver's native print-to-PDF support (`TabDriver::print_pdf`).

use async_trait::async_trait;
use browse_core::{PdfMargin, PdfOptions, Tool, ToolContext, ToolOutput, ToolSpec};
use serde_json::{Value, json};

use crate::{arg_bool, arg_f64, arg_str, bail_user, files, json_output, respond, tab_schema, target_tab};

const FORMATS: &[(&str, (f64, f64))] = &[
    ("Letter", (8.5, 11.0)),
    ("Legal", (8.5, 14.0)),
    ("Tabloid", (11.0, 17.0)),
    ("Ledger", (17.0, 11.0)),
    ("A0", (33.1, 46.8)),
    ("A1", (23.4, 33.1)),
    ("A2", (16.54, 23.4)),
    ("A3", (11.7, 16.54)),
    ("A4", (8.27, 11.7)),
    ("A5", (5.83, 8.27)),
    ("A6", (4.13, 5.83)),
];

fn paper_format(name: &str) -> anyhow::Result<(f64, f64)> {
    FORMATS
        .iter()
        .find(|(label, _)| label.eq_ignore_ascii_case(name))
        .map(|(_, size)| *size)
        .ok_or_else(|| {
            let names: Vec<&str> = FORMATS.iter().map(|(label, _)| *label).collect();
            anyhow::Error::new(crate::UserError(format!(
                "format must be one of: {} (not {name})",
                names.join(", ")
            )))
        })
}

fn positive_inches(args: &Value, name: &str) -> anyhow::Result<Option<f64>> {
    match arg_f64(args, name)? {
        None => Ok(None),
        Some(value) if value.is_finite() && value > 0.0 => Ok(Some(value)),
        Some(_) => bail_user!("{name} must be a positive number (in inches)"),
    }
}

fn parse_margin(args: &Value) -> anyhow::Result<PdfMargin> {
    let map = match args.get("margin") {
        None | Some(Value::Null) => return Ok(PdfMargin::default()),
        Some(Value::Object(map)) => map,
        Some(_) => bail_user!("margin must be an object with optional top, right, bottom and left numbers"),
    };
    for key in map.keys() {
        if !matches!(key.as_str(), "top" | "right" | "bottom" | "left") {
            bail_user!("margin only accepts top, right, bottom and left (not {key})");
        }
    }
    let side = |name: &str| -> anyhow::Result<Option<f64>> {
        match map.get(name) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Number(number)) => match number.as_f64() {
                Some(value) if value.is_finite() && value >= 0.0 => Ok(Some(value)),
                _ => bail_user!("margin.{name} must be a non-negative number (in inches)"),
            },
            Some(_) => bail_user!("margin.{name} must be a non-negative number (in inches)"),
        }
    };
    Ok(PdfMargin {
        top: side("top")?,
        right: side("right")?,
        bottom: side("bottom")?,
        left: side("left")?,
    })
}

fn parse_options(args: &Value) -> anyhow::Result<PdfOptions> {
    let landscape = arg_bool(args, "landscape")?.unwrap_or(false);
    let print_background = arg_bool(args, "printBackground")?.unwrap_or(true);
    let prefer_css_page_size = arg_bool(args, "preferCSSPageSize")?.unwrap_or(false);
    let scale = match arg_f64(args, "scale")? {
        None => None,
        Some(value) if value.is_finite() && (0.1..=2.0).contains(&value) => Some(value),
        Some(_) => bail_user!("scale must be a number from 0.1 to 2.0"),
    };
    let format = arg_str(args, "format")?;
    let width = positive_inches(args, "width")?;
    let height = positive_inches(args, "height")?;
    if format.is_some() && (width.is_some() || height.is_some()) {
        bail_user!("use either format or width/height, not both");
    }
    let (paper_width, paper_height) = match format {
        Some(name) => {
            let (w, h) = paper_format(name)?;
            (Some(w), Some(h))
        }
        None => (width, height),
    };
    let margin = parse_margin(args)?;
    let page_ranges = arg_str(args, "pageRanges")?
        .map(str::trim)
        .filter(|ranges| !ranges.is_empty())
        .map(str::to_string);
    Ok(PdfOptions {
        landscape,
        print_background,
        scale,
        paper_width,
        paper_height,
        margin,
        page_ranges,
        prefer_css_page_size,
    })
}

pub(crate) struct PdfTool;

#[async_trait]
impl Tool for PdfTool {
    fn spec(&self) -> ToolSpec {
        let format_names: Vec<&str> = FORMATS.iter().map(|(label, _)| *label).collect();
        ToolSpec {
            name: "pdf".into(),
            description: "Export the tab as a PDF file. Saves to path inside the file roots (or a generated .pdf \
                in the private files folder when path is omitted) and returns {path, bytes}."
                .into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "tab": tab_schema(),
                    "path": { "type": "string", "description": "Output PDF path: absolute inside the file roots (in a private folder you own, not directly in a shared temp folder), or relative (saved in a private folder in the first root). Replaces an existing file; omit to save a generated .pdf in the private files folder." },
                    "landscape": { "type": "boolean", "description": "Landscape orientation (default false)." },
                    "printBackground": { "type": "boolean", "description": "Print background graphics (default true)." },
                    "preferCSSPageSize": { "type": "boolean", "description": "Use page size declared by CSS @page (default false)." },
                    "scale": { "type": "number", "minimum": 0.1, "maximum": 2.0, "description": "Scale of the webpage rendering, from 0.1 to 2.0 (default 1.0)." },
                    "format": { "type": "string", "enum": format_names, "description": "Paper size preset. Cannot be combined with width or height." },
                    "width": { "type": "number", "exclusiveMinimum": 0, "description": "Paper width in inches. Cannot be combined with format." },
                    "height": { "type": "number", "exclusiveMinimum": 0, "description": "Paper height in inches. Cannot be combined with format." },
                    "margin": {
                        "type": "object",
                        "description": "Page margins in inches (non-negative).",
                        "properties": {
                            "top": { "type": "number", "minimum": 0 },
                            "right": { "type": "number", "minimum": 0 },
                            "bottom": { "type": "number", "minimum": 0 },
                            "left": { "type": "number", "minimum": 0 }
                        },
                        "additionalProperties": false
                    },
                    "pageRanges": { "type": "string", "description": "Paper ranges to print, e.g. \"1-3, 5\"." }
                },
                "required": ["tab"],
                "additionalProperties": false
            }),
            output_schema: Some(browse_core::output_schema(
                json!({
                    "path": { "type": "string", "description": "Saved PDF file path" },
                    "bytes": { "type": "integer", "description": "PDF file size in bytes" }
                }),
                &["path", "bytes"],
            )),
        }
    }

    async fn call(&self, ctx: ToolContext, args: Value) -> anyhow::Result<ToolOutput> {
        respond(
            async {
                let tab = target_tab(&args)?;
                let options = parse_options(&args)?;
                let path = match arg_str(&args, "path")? {
                    Some(raw) => files::output_path(&ctx.file_roots, raw, "pdf path")?,
                    None => files::generated_output_path(&ctx.file_roots, "page", "pdf", "pdf path")?,
                };
                let driver = ctx.browser.tab_driver(tab).await?;
                let bytes = driver.print_pdf(options).await?;
                files::write(&ctx.file_roots, &path, &bytes, "pdf path")?;
                json_output(&json!({
                    "path": path,
                    "bytes": bytes.len(),
                }))
            }
            .await,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use async_trait::async_trait;
    use base64::Engine;
    use browse_core::{Browser, GuardedTabDriver, HandoffResult, TabDriver, TabId, TabInfo, TabOptions, TabPolicy, TabState, ToolContext};

    use super::*;
    use crate::testing::{FakeCdp, call, context};

    const SAMPLE_PDF: &[u8] = b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF\n";

    fn private_root(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("browse-capture-pdf-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        std::fs::canonicalize(root).unwrap()
    }

    fn fake_pdf_cdp() -> Arc<FakeCdp> {
        let cdp = FakeCdp::new();
        cdp.reply(
            "Page.printToPDF",
            json!({ "data": base64::engine::general_purpose::STANDARD.encode(SAMPLE_PDF) }),
        );
        cdp
    }

    #[test]
    fn paper_formats_map_to_inches() {
        assert_eq!(paper_format("Letter").unwrap(), (8.5, 11.0));
        assert_eq!(paper_format("a4").unwrap(), (8.27, 11.7));
        assert_eq!(paper_format("Legal").unwrap(), (8.5, 14.0));
        assert_eq!(paper_format("Tabloid").unwrap(), (11.0, 17.0));
        assert_eq!(paper_format("Ledger").unwrap(), (17.0, 11.0));
        assert_eq!(paper_format("A0").unwrap(), (33.1, 46.8));
        assert_eq!(paper_format("A6").unwrap(), (4.13, 5.83));
        assert!(paper_format("B5").is_err());
    }

    #[test]
    fn option_validation_rejects_invalid_inputs() {
        assert!(parse_options(&json!({ "scale": 0.05 })).is_err());
        assert!(parse_options(&json!({ "scale": 2.5 })).is_err());
        assert!(parse_options(&json!({ "width": 0 })).is_err());
        assert!(parse_options(&json!({ "height": -1.0 })).is_err());
        assert!(parse_options(&json!({ "format": "A4", "width": 8.5 })).is_err());
        assert!(parse_options(&json!({ "format": "Letter", "height": 11.0 })).is_err());
        assert!(parse_options(&json!({ "margin": { "top": -0.1 } })).is_err());
        assert!(parse_options(&json!({ "margin": { "unknown": 1.0 } })).is_err());
        assert!(parse_options(&json!({ "margin": "1in" })).is_err());
        assert!(parse_options(&json!({ "landscape": "yes" })).is_err());

        let defaults = parse_options(&json!({})).unwrap();
        assert!(!defaults.landscape);
        assert!(defaults.print_background);
        assert!(!defaults.prefer_css_page_size);
        assert_eq!(defaults.scale, None);
        assert_eq!(defaults.paper_width, None);
        assert_eq!(defaults.paper_height, None);
        assert!(defaults.margin.is_empty());
        assert_eq!(defaults.page_ranges, None);
    }

    #[tokio::test]
    async fn exports_pdf_to_explicit_path_and_forwards_cdp_params() {
        let root = private_root("explicit");
        let cdp = fake_pdf_cdp();
        let ctx = context(cdp.clone(), vec![root.clone()]);
        let (is_error, result) = call(
            &ctx,
            &PdfTool,
            json!({
                "path": "docs/invoice.pdf",
                "landscape": true,
                "printBackground": false,
                "preferCSSPageSize": true,
                "scale": 0.8,
                "format": "A4",
                "margin": { "top": 0.5, "right": 0.4, "bottom": 0.5, "left": 0.4 },
                "pageRanges": "1-2, 4"
            }),
        )
        .await;
        assert!(!is_error, "{result}");
        let expected_path = root.join("docs/invoice.pdf");
        assert_eq!(result["path"], json!(expected_path));
        assert_eq!(result["bytes"], json!(SAMPLE_PDF.len()));
        assert_eq!(std::fs::read(&expected_path).unwrap(), SAMPLE_PDF);

        let calls = cdp.calls("Page.printToPDF");
        assert_eq!(calls.len(), 1);
        let params = &calls[0].0;
        assert_eq!(params["transferMode"], json!("ReturnAsBase64"));
        assert_eq!(params["landscape"], json!(true));
        assert_eq!(params["printBackground"], json!(false));
        assert_eq!(params["preferCSSPageSize"], json!(true));
        assert_eq!(params["scale"], json!(0.8));
        assert_eq!(params["paperWidth"], json!(8.27));
        assert_eq!(params["paperHeight"], json!(11.7));
        assert_eq!(params["marginTop"], json!(0.5));
        assert_eq!(params["marginRight"], json!(0.4));
        assert_eq!(params["marginBottom"], json!(0.5));
        assert_eq!(params["marginLeft"], json!(0.4));
        assert_eq!(params["pageRanges"], json!("1-2, 4"));

        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn omitted_path_generates_pdf_in_file_root_and_outside_root_is_refused() {
        let root = private_root("generated");
        let cdp = fake_pdf_cdp();
        let ctx = context(cdp.clone(), vec![root.clone()]);

        let (is_error, result) = call(&ctx, &PdfTool, json!({ "width": 6.0, "height": 9.0 })).await;
        assert!(!is_error, "{result}");
        let saved = PathBuf::from(result["path"].as_str().unwrap());
        assert!(saved.starts_with(&root), "{}", saved.display());
        assert_eq!(saved.extension().and_then(|e| e.to_str()), Some("pdf"));
        assert_eq!(result["bytes"], json!(SAMPLE_PDF.len()));
        assert_eq!(std::fs::read(&saved).unwrap(), SAMPLE_PDF);

        let (is_error, err) = call(&ctx, &PdfTool, json!({ "path": "/etc/escape.pdf" })).await;
        assert!(is_error);
        assert!(err.as_str().unwrap().contains("outside the file roots"), "{err}");
        // Refused before calling the browser.
        assert_eq!(cdp.calls("Page.printToPDF").len(), 1);

        std::fs::remove_dir_all(root).unwrap();
    }

    struct ReadOnlyPolicy;

    #[async_trait]
    impl TabPolicy for ReadOnlyPolicy {
        fn is_read_only(&self) -> bool {
            true
        }
    }

    struct ReadOnlyBrowser {
        driver: Arc<dyn TabDriver>,
        state: Arc<TabState>,
    }

    #[async_trait]
    impl Browser for ReadOnlyBrowser {
        async fn open_tab(&self, _: Option<&str>, _: &TabOptions) -> anyhow::Result<TabInfo> {
            anyhow::bail!("not in tests")
        }
        async fn tabs(&self) -> anyhow::Result<Vec<TabInfo>> {
            Ok(vec![])
        }
        async fn close_tab(&self, _: TabId) -> anyhow::Result<()> {
            Ok(())
        }
        async fn tab_driver(&self, _: TabId) -> anyhow::Result<Arc<dyn TabDriver>> {
            Ok(self.driver.clone())
        }
        async fn state(&self, _: TabId) -> anyhow::Result<Arc<TabState>> {
            Ok(self.state.clone())
        }
        async fn handoff(&self, _: TabId, _: &str) -> anyhow::Result<HandoffResult> {
            anyhow::bail!("not in tests")
        }
        async fn read_only(&self, _: TabId) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn read_only_tab_can_export_pdf() {
        let root = private_root("readonly");
        let cdp = fake_pdf_cdp();
        let inner: Arc<dyn TabDriver> = browse_cdp::CdpTabDriver::new(cdp.clone());
        let guarded: Arc<dyn TabDriver> = GuardedTabDriver::new(inner, Arc::new(ReadOnlyPolicy));
        let ctx = ToolContext {
            browser: Arc::new(ReadOnlyBrowser { driver: guarded, state: Arc::new(TabState::default()) }),
            file_roots: vec![root.clone()],
        };

        let (is_error, result) = call(&ctx, &PdfTool, json!({ "path": "ro.pdf" })).await;
        assert!(!is_error, "{result}");
        assert_eq!(std::fs::read(root.join("ro.pdf")).unwrap(), SAMPLE_PDF);

        std::fs::remove_dir_all(root).unwrap();
    }
}
