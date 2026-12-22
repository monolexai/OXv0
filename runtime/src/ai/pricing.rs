use monometer_pricing::{CostSource, Resolution};
use serde_json::{json, Value};

fn resolution(model: &str, option: &str, at: &str, context: u64) -> Resolution {
    monometer_pricing::resolve(model, option, at, context)
}

pub fn recorded_cost(provider:&str,raw:Option<&Value>)->Option<f64> {
    if provider!="openrouter" {return None;}
    raw?.get("cost")?.as_f64().filter(|cost|cost.is_finite()&&*cost>=0.0)
}

pub fn catalog_price(provider: &str, model: &str, metadata: Option<&super::model_registry::Model>) -> Value {
    if let Some(server) = ox_auth::server(provider) {
        return ox_ai::model_store::server::price(&server, model).unwrap_or_else(|| json!({"state":"unknown","source":"unpriced"}));
    }
    if let Ok(Some(observed)) = ox_auth::probe_observed_for_request(provider) {
        let presentation = observed.auth.presentation();
        if presentation.billing == ox_auth::BillingKind::AccountIncluded {
            let scoped = metadata.is_some_and(|metadata| !metadata.catalog_unverified
                && metadata.provider == provider && metadata.id == model
                && metadata.catalog_scope.as_ref().is_some_and(|scope| scope.matches_auth(&observed.observation)));
            return if scoped {
                json!({"state":"included","source":"subscription","authority":presentation.authority,
                    "accountRef":observed.observation.account_ref})
            } else {
                json!({"state":"unknown","source":"unpriced","reason":"model has no matching account catalog scope"})
            };
        }
        if presentation.billing == ox_auth::BillingKind::Unknown {
            return json!({"state":"unknown","source":"unpriced","reason":"account billing not reported"});
        }
    }
    if matches!(provider,"openai-codex"|"openai-codex-device") {
        return json!({"state":"unknown","source":"unpriced"});
    }
    let at = chrono::Utc::now().to_rfc3339();
    let rate = resolution(model,"",&at,0);
    if rate.source == CostSource::Unpriced {
        return json!({"state":"unknown","source":"unpriced"});
    }
    let mut variants = Vec::new();
    if rate.source == CostSource::Exact {
        let context = metadata.and_then(|metadata|metadata.context_window).map(u64::from).unwrap_or(0);
        for (option, context) in [("",context),("fast",0)] {
            if option == "fast" && !matches!(provider,"openai"|"openai-codex") {continue;}
            let other = resolution(model,option,&at,context);
            if other.source == CostSource::Exact && other.rates != rate.rates {
                variants.push(json!({"option":option,"contextTokens":context,
                    "perMillion":{"input":other.rates.input,"output":other.rates.output,
                        "cacheRead":other.rates.cache_read,"cacheWrite":other.rates.cache_write_5m},
                    "source":other.source.as_str(),"row":other.row}));
            }
        }
    }
    json!({"state":if variants.is_empty(){"priced"}else{"varies"},"perMillion":{"input":rate.rates.input,"output":rate.rates.output,
        "cacheRead":rate.rates.cache_read,"cacheWrite":rate.rates.cache_write_5m},
        "source":rate.source.as_str(),"catalog":monometer_pricing::baseline_version(),"row":rate.row,
        "at":at,"variants":variants})
}

pub fn apply_server(usage: &mut Value, price: Option<&Value>) {
    let part = |tokens: &str| Some(usage[tokens].as_u64()? as f64 * price?["perMillion"][tokens].as_f64()? / 1_000_000.0);
    let (Some(input), Some(output), Some(read), Some(write)) = (part("input"), part("output"), part("cacheRead"), part("cacheWrite")) else {
        usage["cost"] = Value::Null; usage["costSource"] = json!("unpriced"); usage["costAvailable"] = json!(false); return;
    };
    usage["cost"] = json!({"input":input,"output":output,"cacheRead":read,"cacheWrite":write,"total":input + output + read + write});
    usage["costSource"] = json!("table"); usage["costAvailable"] = json!(true);
}

pub fn apply_response(usage:&mut Value,model:&str,provider:&str,tier:Option<&str>,at:&str,billing_kind:&str) {
    if let Some(object)=usage.as_object_mut() {
        for field in ["pricingReason","rateSource","pricingCatalog","pricingRow"] {object.remove(field);}
    }
    let option=match tier {
        None|Some(""|"default"|"auto"|"standard")=>Some(""),
        Some("priority"|"fast") if matches!(provider,"openai"|"openai-codex")=>Some("fast"),
        Some(_)=>None,
    };
    if let Some(option)=option {apply(usage,model,option,at,billing_kind);return;}
    let native=usage.pointer("/cost/total").and_then(Value::as_f64).is_some_and(|value|value.is_finite()&&value>=0.0);
    if native||billing_kind=="subscription" {apply(usage,model,"",at,billing_kind);return;}
    usage["cost"]=Value::Null;usage["costSource"]=json!("unpriced");usage["costAvailable"]=json!(false);
    usage["pricingReason"]=json!("reported service tier has no admitted pricing mapping");
}

pub fn apply(usage: &mut Value, model: &str, option: &str, at: &str, billing_kind: &str) {
    if let Some(object) = usage.as_object_mut() { object.remove("pricingReason"); }
    if usage.pointer("/cost/total").and_then(Value::as_f64).is_some_and(|value| value.is_finite() && value >= 0.0) {
        usage["costSource"] = json!("provider"); usage["costAvailable"]=json!(true); return;
    }
    if matches!(billing_kind,"oauth"|"unknown") {
        usage["cost"] = Value::Null; usage["costSource"] = json!("unpriced");
        usage["costAvailable"] = json!(false);
        usage["pricingReason"] = json!("account authentication does not establish billing eligibility");
        return;
    }
    if billing_kind == "subscription" {
        usage["cost"] = Value::Null; usage["costSource"] = json!("subscription");
        usage["costAvailable"] = json!(false); return;
    }
    let Some((input,output,read,write)) = usage["input"].as_u64().zip(usage["output"].as_u64())
        .zip(usage["cacheRead"].as_u64()).zip(usage["cacheWrite"].as_u64())
        .map(|(((i,o),r),w)|(i,o,r,w)) else {
            usage["cost"]=Value::Null; usage["costSource"]=json!("unpriced"); usage["costAvailable"]=json!(false); return;
        };
    let Some(context) = input.checked_add(read).and_then(|n|n.checked_add(write)) else {
        usage["cost"]=Value::Null; usage["costSource"]=json!("unpriced"); usage["costAvailable"]=json!(false); return;
    };
    let rate=resolution(model,option,at,context);
    if rate.source==CostSource::Unpriced {
        usage["cost"]=Value::Null; usage["costSource"]=json!("unpriced");
        usage["costAvailable"]=json!(false); return;
    }
    let hour=usage["cacheWrite1h"].as_u64().unwrap_or(0).min(write);
    let input_cost=input as f64 * rate.rates.input / 1_000_000.0;
    let output_cost=output as f64 * rate.rates.output / 1_000_000.0;
    let read_cost=read as f64 * rate.rates.cache_read / 1_000_000.0;
    let write_cost=((write-hour) as f64 * rate.rates.cache_write_5m + hour as f64 * rate.rates.cache_write_1h) / 1_000_000.0;
    usage["cost"]=json!({"input":input_cost,"output":output_cost,"cacheRead":read_cost,
        "cacheWrite":write_cost,"total":input_cost+output_cost+read_cost+write_cost});
    usage["costSource"]=json!("table"); usage["costAvailable"]=json!(true);
    usage["rateSource"]=json!(rate.source.as_str());
    usage["pricingCatalog"]=json!(monometer_pricing::baseline_version());
    usage["pricingRow"]=json!(rate.row);
}

