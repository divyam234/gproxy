//! Sentinel turnstile solver: a Rust transcription of gpt4free's
//! `openai/turnstile_vm.py` (itself a faithful transcription of the
//! chatgpt.com sentinel SDK VM, `Et` in the minified bundle, loaded via
//! `backend-api/sentinel/frame.html`).
//!
//! The register map IS the dispatch table: executing `[code, *args]` looks
//! up `regs[code]` and calls it. Handlers and data share one map, so
//! programs rebind opcodes to randomized slots and call handlers through
//! call ops (7/17 evaluate register args; 13/20/21/23 forward raw args).
//! Op 2 stores raw values; op 0 re-enters a nested challenge blob XORed
//! with the requirements token sent to prepare; op 3 resolves with the
//! raw argument's string coercion (programs therefore copy the resolve
//! handler to a scratch register and call it via op 7 with an evaluated
//! register argument — exactly as the Python VM behaves).
//!
//! JS value semantics (string/number coercions, strict equality, `<`,
//! `+`) follow the Python transcription, including its quirks
//! (undefined == null under `===`, Python-style list indexing).

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::Value;

use super::id;
use super::pow_new::py_json_dumps;

/// Safety bound the Python VM lacks (a self-replacing program could spin
/// forever); far above any real challenge program length.
const MAX_OPS: usize = 2_000_000;

/// A JS value in the VM. Objects and arrays are reference types (shared
/// `Rc`), matching Python dict/list aliasing: `Reflect.set` and list
/// appends mutate the stored value in place.
#[derive(Clone)]
enum JsVal {
    Undefined,
    Null,
    Bool(bool),
    Num(f64),
    Str(String),
    Array(Rc<RefCell<Vec<JsVal>>>),
    /// Insertion-ordered string map.
    Object(Rc<RefCell<Vec<(String, JsVal)>>>),
    /// The register map itself (op 12), readable via index ops.
    RegMap,
    Fn(Rc<FnVal>),
}

enum FnVal {
    /// A built-in opcode handler, dispatched by code.
    Op(u8),
    /// An op-30 closure: bind call args to slots, swap in the body as the
    /// program, drain it, and yield `result_reg`.
    Closure {
        bind_slots: Vec<JsVal>,
        body: Vec<JsVal>,
        result_reg: JsVal,
    },
    Builtin(Builtin),
    /// A DOM element method bound to its receiver.
    BoundMethod {
        receiver: JsVal,
        kind: BoundKind,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Builtin {
    Noop,
    PerfNow,
    MathRandom,
    ObjectCreate,
    ObjectKeys,
    ReflectSet,
    CreateElement,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BoundKind {
    GetRect,
    Noop,
}

fn array(items: Vec<JsVal>) -> JsVal {
    JsVal::Array(Rc::new(RefCell::new(items)))
}

fn object(entries: Vec<(String, JsVal)>) -> JsVal {
    JsVal::Object(Rc::new(RefCell::new(entries)))
}

fn obj_get(value: &JsVal, key: &str) -> Option<JsVal> {
    match value {
        JsVal::Object(map) => map
            .borrow()
            .iter()
            .rev()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.clone()),
        _ => None,
    }
}

fn obj_insert(value: &JsVal, key: String, val: JsVal) {
    if let JsVal::Object(map) = value {
        let mut map = map.borrow_mut();
        if let Some(slot) = map.iter_mut().rev().find(|(k, _)| *k == key) {
            slot.1 = val;
        } else {
            map.push((key, val));
        }
    }
}

fn key_of(value: &JsVal) -> Option<String> {
    match value {
        JsVal::Num(n) => Some(num_key(*n)),
        JsVal::Str(s) => Some(s.clone()),
        JsVal::Bool(b) => Some(if *b { "true".into() } else { "false".into() }),
        _ => None,
    }
}

fn num_key(n: f64) -> String {
    if n.is_finite() && n.fract() == 0.0 && n.abs() <= 9_007_199_254_740_992.0 {
        format!("{}", n as i64)
    } else {
        js_num_to_string(n)
    }
}

/// JS `String(number)` (Python `repr` for non-integers in the reference).
fn js_num_to_string(n: f64) -> String {
    if n.is_nan() {
        return "nan".into();
    }
    if n.is_infinite() {
        return if n > 0.0 { "inf".into() } else { "-inf".into() };
    }
    if n.fract() == 0.0 && n.abs() <= 9_007_199_254_740_992.0 {
        return format!("{}", n as i64);
    }
    serde_json::Number::from_f64(n)
        .map(|v| v.to_string())
        .unwrap_or_else(|| "0".into())
}

/// JS `"" + v` coercion. Errors where Python `json.dumps` would raise on
/// unserializable containers.
fn js_to_string(value: &JsVal) -> Result<String, String> {
    Ok(match value {
        JsVal::Undefined | JsVal::RegMap => "undefined".into(),
        JsVal::Null => "null".into(),
        JsVal::Bool(b) => if *b { "true" } else { "false" }.into(),
        JsVal::Num(n) => js_num_to_string(*n),
        JsVal::Str(s) => s.clone(),
        JsVal::Array(_) | JsVal::Object(_) => {
            let json = js_to_json(value).ok_or_else(|| "unserializable value".to_string())?;
            py_json_dumps(&json)
        }
        JsVal::Fn(_) => return Err("unserializable function".into()),
    })
}

fn js_to_json(value: &JsVal) -> Option<Value> {
    Some(match value {
        JsVal::Undefined | JsVal::Fn(_) | JsVal::RegMap => return None,
        JsVal::Null => Value::Null,
        JsVal::Bool(b) => Value::Bool(*b),
        JsVal::Num(n) => serde_json::Number::from_f64(*n).map(Value::Number)?,
        JsVal::Str(s) => Value::String(s.clone()),
        JsVal::Array(items) => {
            let items = items.borrow();
            let mut out = Vec::with_capacity(items.len());
            for item in items.iter() {
                out.push(js_to_json(item)?);
            }
            Value::Array(out)
        }
        JsVal::Object(map) => {
            let map = map.borrow();
            let mut out = serde_json::Map::new();
            for (k, v) in map.iter() {
                out.insert(k.clone(), js_to_json(v)?);
            }
            Value::Object(out)
        }
    })
}

fn js_to_num(value: &JsVal) -> f64 {
    match value {
        JsVal::Bool(b) => {
            if *b {
                1.0
            } else {
                0.0
            }
        }
        JsVal::Num(n) => *n,
        JsVal::Str(s) => parse_js_number(s).unwrap_or(0.0),
        _ => 0.0,
    }
}

fn parse_js_number(s: &str) -> Option<f64> {
    let t = s.trim();
    if t.is_empty() {
        return Some(0.0);
    }
    t.parse::<f64>().ok()
}

fn js_strict_eq(a: &JsVal, b: &JsVal) -> bool {
    use JsVal::*;
    match (a, b) {
        (Undefined | Null, Undefined | Null) => true,
        (Undefined | Null, _) | (_, Undefined | Null) => false,
        (Bool(x), Bool(y)) => x == y,
        (Bool(_), _) | (_, Bool(_)) => false,
        (Num(x), Num(y)) => x == y,
        (Num(_), _) | (_, Num(_)) => false,
        (Str(x), Str(y)) => x == y,
        (Str(_), _) | (_, Str(_)) => false,
        (Array(_), Array(_)) | (Object(_), Object(_)) => py_deep_eq(a, b),
        (Fn(x), Fn(y)) => Rc::ptr_eq(x, y),
        _ => false,
    }
}

/// Python `==` for containers (used by op 27 list.remove): deep equality
/// with the Python bool/number crossover (True == 1).
fn py_deep_eq(a: &JsVal, b: &JsVal) -> bool {
    use JsVal::*;
    match (a, b) {
        (Array(x), Array(y)) => {
            let (x, y) = (x.borrow(), y.borrow());
            x.len() == y.len() && x.iter().zip(y.iter()).all(|(p, q)| py_deep_eq(p, q))
        }
        (Object(x), Object(y)) => {
            let (x, y) = (x.borrow(), y.borrow());
            x.len() == y.len()
                && x.iter().all(|(k, v)| {
                    y.iter()
                        .rev()
                        .find(|(k2, _)| k2 == k)
                        .is_some_and(|(_, v2)| py_deep_eq(v, v2))
                })
        }
        (Bool(x), Num(y)) | (Num(y), Bool(x)) => (*x as u8) as f64 == *y,
        _ => js_strict_eq(a, b),
    }
}

fn js_add(a: &JsVal, b: &JsVal) -> Result<JsVal, String> {
    if let (JsVal::Num(x), JsVal::Num(y)) = (a, b) {
        return Ok(JsVal::Num(x + y));
    }
    Ok(JsVal::Str(format!(
        "{}{}",
        js_to_string(a)?,
        js_to_string(b)?
    )))
}

fn js_lt(a: &JsVal, b: &JsVal) -> bool {
    match (a, b) {
        (JsVal::Str(x), JsVal::Str(y)) => x < y,
        (JsVal::Str(x), _) => parse_js_number(x).is_some_and(|n| n < js_to_num(b)),
        (_, JsVal::Str(y)) => parse_js_number(y).is_some_and(|n| js_to_num(a) < n),
        _ => js_to_num(a) < js_to_num(b),
    }
}

fn xor_cipher(data: &str, key: &str) -> Option<String> {
    if key.is_empty() {
        return None;
    }
    let key_chars: Vec<char> = key.chars().collect();
    let mut out = String::with_capacity(data.len());
    for (i, c) in data.chars().enumerate() {
        let code = c as u32 ^ key_chars[i % key_chars.len()] as u32;
        out.push(char::from_u32(code)?);
    }
    Some(out)
}

/// Python `base64.b64decode` with validation off: non-alphabet bytes are
/// discarded, missing padding is restored.
fn b64decode_forgiving(s: &str) -> Option<Vec<u8>> {
    let filtered: String = s
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '+' || *c == '/' || *c == '=')
        .collect();
    let mut padded = filtered;
    while !padded.len().is_multiple_of(4) {
        padded.push('=');
    }
    STANDARD.decode(padded.as_bytes()).ok()
}

fn from_json(value: &Value) -> JsVal {
    match value {
        Value::Null => JsVal::Null,
        Value::Bool(b) => JsVal::Bool(*b),
        Value::Number(n) => JsVal::Num(n.as_f64().unwrap_or(0.0)),
        Value::String(s) => JsVal::Str(s.clone()),
        Value::Array(items) => array(items.iter().map(from_json).collect()),
        Value::Object(map) => object(map.iter().map(|(k, v)| (k.clone(), from_json(v))).collect()),
    }
}

struct Vm {
    regs: HashMap<String, JsVal>,
    resolved: Option<String>,
    rejected: Option<String>,
    op_count: usize,
    start_ms: i64,
    script_srcs: Vec<String>,
}

impl Vm {
    fn new(
        program: Vec<JsVal>,
        requirements_token: &str,
        user_agent: &str,
        script_srcs: Vec<String>,
    ) -> Self {
        let mut vm = Self {
            regs: HashMap::new(),
            resolved: None,
            rejected: None,
            op_count: 0,
            start_ms: id::now_ms(),
            script_srcs,
        };
        for code in [
            0u8, 1, 2, 3, 4, 5, 6, 7, 8, 11, 12, 13, 14, 15, 17, 18, 19, 20, 21, 22, 23, 24, 25,
            26, 27, 28, 29, 30, 33, 34, 35,
        ] {
            vm.regs
                .insert(code.to_string(), JsVal::Fn(Rc::new(FnVal::Op(code))));
        }
        vm.regs.insert("9".into(), array(program));
        vm.regs.insert("10".into(), make_window(user_agent));
        vm.regs
            .insert("16".into(), JsVal::Str(requirements_token.to_string()));
        vm
    }

    fn get(&self, key: &JsVal) -> JsVal {
        key_of(key)
            .and_then(|k| self.regs.get(&k).cloned())
            .unwrap_or(JsVal::Undefined)
    }

    fn set(&mut self, key: &JsVal, value: JsVal) {
        if let Some(k) = key_of(key) {
            self.regs.insert(k, value);
        }
    }

    fn run(&mut self) {
        while self.resolved.is_none() && self.rejected.is_none() {
            if self.op_count > MAX_OPS {
                self.rejected = Some("op limit exceeded".into());
                return;
            }
            let op = {
                let queue = self.regs.get_mut("9");
                match queue {
                    Some(JsVal::Array(items)) => {
                        let mut items = items.borrow_mut();
                        if items.is_empty() {
                            None
                        } else {
                            Some(items.remove(0))
                        }
                    }
                    _ => None,
                }
            };
            let Some(JsVal::Array(parts)) = op else {
                break;
            };
            let parts = parts.borrow().clone();
            if parts.is_empty() {
                continue;
            }
            self.op_count += 1;
            let (code, args) = parts.split_first().expect("non-empty");
            let handler = self.get(code);
            if !matches!(handler, JsVal::Fn(_)) {
                continue;
            }
            if let Err(message) = self.call(handler, args.to_vec()) {
                self.rejected = Some(message);
                return;
            }
        }
    }

    /// Python `_call_handler`: non-callables yield `None` (our Null).
    fn call(&mut self, target: JsVal, args: Vec<JsVal>) -> Result<JsVal, String> {
        let JsVal::Fn(f) = target else {
            return Ok(JsVal::Null);
        };
        match &*f {
            FnVal::Op(code) => self.dispatch_op(*code, args),
            FnVal::Closure {
                bind_slots,
                body,
                result_reg,
            } => {
                let (bind_slots, body, result_reg) =
                    (bind_slots.clone(), body.clone(), result_reg.clone());
                let saved = self.get(&JsVal::Num(9.0));
                for (slot, arg) in bind_slots.iter().zip(args.iter()) {
                    self.set(slot, arg.clone());
                }
                self.set(&JsVal::Num(9.0), array(body));
                self.run();
                let result = self.get(&result_reg);
                self.set(
                    &JsVal::Num(9.0),
                    if matches!(saved, JsVal::Array(_)) {
                        saved
                    } else {
                        array(Vec::new())
                    },
                );
                Ok(result)
            }
            FnVal::Builtin(kind) => self.call_builtin(*kind, args),
            FnVal::BoundMethod { receiver, kind } => {
                let (receiver, kind) = (receiver.clone(), *kind);
                match kind {
                    BoundKind::Noop => Ok(JsVal::Null),
                    BoundKind::GetRect => Ok(get_rect(&receiver)),
                }
            }
        }
    }

    fn call_builtin(&mut self, kind: Builtin, args: Vec<JsVal>) -> Result<JsVal, String> {
        match kind {
            Builtin::Noop => Ok(JsVal::Null),
            Builtin::PerfNow => Ok(JsVal::Num(
                (id::now_ms() - self.start_ms) as f64 + id::rand_f64(),
            )),
            Builtin::MathRandom => Ok(JsVal::Num(id::rand_f64())),
            Builtin::ObjectCreate => Ok(object(Vec::new())),
            Builtin::ObjectKeys => Ok(match args.first() {
                Some(JsVal::Object(map)) => {
                    let keys: Vec<JsVal> = map
                        .borrow()
                        .iter()
                        .map(|(k, _)| JsVal::Str(k.clone()))
                        .collect();
                    array(keys)
                }
                _ => array(Vec::new()),
            }),
            Builtin::ReflectSet => {
                if let (Some(obj), Some(key), Some(value)) =
                    (args.first(), args.get(1), args.get(2))
                {
                    let key = js_to_string(key)?;
                    obj_insert(obj, key, value.clone());
                }
                Ok(JsVal::Null)
            }
            Builtin::CreateElement => Ok(make_element(
                args.first()
                    .map(|v| js_to_string(v).unwrap_or_default())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "div".into()),
            )),
        }
    }

    fn arg(args: &[JsVal], index: usize, code: u8) -> Result<&JsVal, String> {
        args.get(index)
            .ok_or_else(|| format!("op {code} missing argument {index}"))
    }

    fn dispatch_op(&mut self, code: u8, args: Vec<JsVal>) -> Result<JsVal, String> {
        let err = |msg: &str| format!("op {code}: {msg}");
        match code {
            0 => {
                // Re-enter: decode a nested challenge with reg[16] as key.
                let dx = js_to_string(Self::arg(&args, 0, code)?)?;
                let raw = b64decode_forgiving(&dx).ok_or_else(|| err("bad dx b64"))?;
                let text = String::from_utf8_lossy(&raw).into_owned();
                let key = js_to_string(&self.get(&JsVal::Num(16.0)))?;
                let decoded = xor_cipher(&text, &key).ok_or_else(|| err("dx xor failed"))?;
                let program: Value =
                    serde_json::from_str(&decoded).map_err(|e| err(&format!("dx json: {e}")))?;
                if let Value::Array(_) = program {
                    self.set(&JsVal::Num(9.0), from_json(&program));
                }
                Ok(JsVal::Null)
            }
            1 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let key = js_to_string(&self.get(&e))?;
                let current = js_to_string(&self.get(&n))?;
                let xored = xor_cipher(&current, &key).ok_or_else(|| err("xor failed"))?;
                self.set(&n, JsVal::Str(xored));
                Ok(JsVal::Null)
            }
            2 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let v = Self::arg(&args, 1, code)?.clone();
                self.set(&n, v);
                Ok(JsVal::Null)
            }
            3 => {
                if self.resolved.is_none() && self.rejected.is_none() {
                    self.resolved =
                        Some(js_to_string(Self::arg(&args, 0, code)?).map_err(|e| err(&e))?);
                }
                Ok(JsVal::Null)
            }
            4 => {
                if self.resolved.is_none() && self.rejected.is_none() {
                    self.rejected =
                        Some(js_to_string(Self::arg(&args, 0, code)?).map_err(|e| err(&e))?);
                }
                Ok(JsVal::Null)
            }
            5 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let cur = self.get(&n);
                let val = self.get(&e);
                if let JsVal::Array(items) = &cur {
                    items.borrow_mut().push(val);
                } else {
                    let next = js_add(&cur, &val)?;
                    self.set(&n, next);
                }
                Ok(JsVal::Null)
            }
            6 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let r = Self::arg(&args, 2, code)?.clone();
                let obj = self.get(&e);
                let key = self.get(&r);
                let result = index_value(self, &obj, &key)?;
                self.set(&n, result);
                Ok(JsVal::Null)
            }
            7 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let fnval = self.get(&n);
                let evaluated: Vec<JsVal> = args[1..].iter().map(|a| self.get(a)).collect();
                self.call(fnval, evaluated)?;
                Ok(JsVal::Null)
            }
            8 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let v = self.get(&e);
                self.set(&n, v);
                Ok(JsVal::Null)
            }
            11 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let pattern = self.get(&e);
                let mut found = JsVal::Null;
                if let JsVal::Str(pattern) = &pattern {
                    for src in &self.script_srcs {
                        if let Some(m) = regex_find(pattern, src) {
                            found = JsVal::Str(m);
                            break;
                        }
                    }
                }
                self.set(&n, found);
                Ok(JsVal::Null)
            }
            12 => {
                let n = Self::arg(&args, 0, code)?.clone();
                self.set(&n, JsVal::RegMap);
                Ok(JsVal::Null)
            }
            13 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let fnval = self.get(&e);
                let result = match self.call(fnval, args[2..].to_vec()) {
                    Ok(v) => v,
                    Err(message) => JsVal::Str(message),
                };
                self.set(&n, result);
                Ok(JsVal::Null)
            }
            14 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let text = js_to_string(&self.get(&e))?;
                let parsed: Result<JsVal, String> = serde_json::from_str(&text)
                    .map(|v| from_json(&v))
                    .map_err(|e| e.to_string());
                self.set(&n, parsed.unwrap_or(JsVal::Undefined));
                Ok(JsVal::Null)
            }
            15 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let v = self.get(&e);
                let text = match js_to_json(&v) {
                    Some(json) => py_json_dumps(&json),
                    None => js_to_string(&v).unwrap_or_else(|_| "undefined".into()),
                };
                self.set(&n, JsVal::Str(text));
                Ok(JsVal::Null)
            }
            17 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let fnval = self.get(&e);
                let evaluated: Vec<JsVal> = args[2..].iter().map(|a| self.get(a)).collect();
                let result = match self.call(fnval, evaluated) {
                    Ok(v) => v,
                    Err(message) => JsVal::Str(message),
                };
                self.set(&n, result);
                Ok(JsVal::Null)
            }
            18 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let text = js_to_string(&self.get(&n))?;
                let decoded = b64decode_forgiving(&text)
                    .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
                    .unwrap_or_default();
                self.set(&n, JsVal::Str(decoded));
                Ok(JsVal::Null)
            }
            19 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let text = js_to_string(&self.get(&n))?;
                self.set(&n, JsVal::Str(STANDARD.encode(text.as_bytes())));
                Ok(JsVal::Null)
            }
            20 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let r = Self::arg(&args, 2, code)?.clone();
                if js_strict_eq(&self.get(&n), &self.get(&e)) {
                    let fnval = self.get(&r);
                    self.call(fnval, args[3..].to_vec())?;
                }
                Ok(JsVal::Null)
            }
            21 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let r = Self::arg(&args, 2, code)?.clone();
                let o = Self::arg(&args, 3, code)?.clone();
                let delta = (js_to_num(&self.get(&n)) - js_to_num(&self.get(&e))).abs();
                if delta > js_to_num(&self.get(&r)) {
                    let fnval = self.get(&o);
                    self.call(fnval, args[4..].to_vec())?;
                }
                Ok(JsVal::Null)
            }
            22 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let sub = Self::arg(&args, 1, code)?.clone();
                let saved = self.get(&JsVal::Num(9.0));
                self.set(
                    &JsVal::Num(9.0),
                    if matches!(sub, JsVal::Array(_)) {
                        sub
                    } else {
                        array(Vec::new())
                    },
                );
                self.run();
                self.set(&n, JsVal::Str("undefined".into()));
                self.set(
                    &JsVal::Num(9.0),
                    if matches!(saved, JsVal::Array(_)) {
                        saved
                    } else {
                        array(Vec::new())
                    },
                );
                Ok(JsVal::Null)
            }
            23 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                if !matches!(self.get(&n), JsVal::Undefined) {
                    let fnval = self.get(&e);
                    self.call(fnval, args[2..].to_vec())?;
                }
                Ok(JsVal::Null)
            }
            24 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let r = Self::arg(&args, 2, code)?.clone();
                let obj = self.get(&e);
                let key = self.get(&r);
                let result = match &obj {
                    JsVal::Object(_) | JsVal::RegMap => index_value(self, &obj, &key)?,
                    _ => JsVal::Str(format!("{}.{}", js_to_string(&obj)?, js_to_string(&key)?)),
                };
                self.set(&n, result);
                Ok(JsVal::Null)
            }
            27 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let cur = self.get(&n);
                let val = self.get(&e);
                match &cur {
                    JsVal::Array(items) => {
                        let mut items = items.borrow_mut();
                        if let Some(pos) = items.iter().position(|item| py_deep_eq(item, &val)) {
                            items.remove(pos);
                        }
                    }
                    _ => {
                        let next = JsVal::Num(js_to_num(&cur) - js_to_num(&val));
                        self.set(&n, next);
                    }
                }
                Ok(JsVal::Null)
            }
            29 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let r = Self::arg(&args, 2, code)?.clone();
                let less = js_lt(&self.get(&e), &self.get(&r));
                self.set(&n, JsVal::Bool(less));
                Ok(JsVal::Null)
            }
            30 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let r = Self::arg(&args, 2, code)?.clone();
                let rest = &args[3..];
                let (bind_slots, body) = match rest.first() {
                    Some(JsVal::Array(slots)) => (slots.borrow().clone(), rest[1..].to_vec()),
                    _ => (Vec::new(), rest.to_vec()),
                };
                let closure = FnVal::Closure {
                    bind_slots,
                    body,
                    result_reg: e.clone(),
                };
                let _ = r;
                self.set(&n, JsVal::Fn(Rc::new(closure)));
                Ok(JsVal::Null)
            }
            33 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let r = Self::arg(&args, 2, code)?.clone();
                let product = JsVal::Num(js_to_num(&self.get(&e)) * js_to_num(&self.get(&r)));
                self.set(&n, product);
                Ok(JsVal::Null)
            }
            34 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let v = self.get(&e);
                self.set(&n, v);
                Ok(JsVal::Null)
            }
            35 => {
                let n = Self::arg(&args, 0, code)?.clone();
                let e = Self::arg(&args, 1, code)?.clone();
                let r = Self::arg(&args, 2, code)?.clone();
                let divisor = js_to_num(&self.get(&r));
                let quotient = if divisor == 0.0 {
                    JsVal::Num(0.0)
                } else {
                    JsVal::Num(js_to_num(&self.get(&e)) / divisor)
                };
                self.set(&n, quotient);
                Ok(JsVal::Null)
            }
            _ => Ok(JsVal::Null),
        }
    }
}

fn index_value(vm: &Vm, obj: &JsVal, key: &JsVal) -> Result<JsVal, String> {
    match obj {
        JsVal::Object(_) => {
            let key = js_to_string(key)?;
            Ok(obj_get(obj, &key).unwrap_or(JsVal::Undefined))
        }
        JsVal::RegMap => Ok(vm.get(key)),
        JsVal::Array(items) => {
            let raw = js_to_num(key) as i64;
            let items = items.borrow();
            let index = if raw < 0 {
                items.len() as i64 + raw
            } else {
                raw
            };
            Ok(if index >= 0 && (index as usize) < items.len() {
                items[index as usize].clone()
            } else {
                JsVal::Undefined
            })
        }
        JsVal::Str(s) => {
            let raw = js_to_num(key) as i64;
            let chars: Vec<char> = s.chars().collect();
            let index = if raw < 0 {
                chars.len() as i64 + raw
            } else {
                raw
            };
            Ok(if index >= 0 && (index as usize) < chars.len() {
                JsVal::Str(chars[index as usize].to_string())
            } else {
                JsVal::Undefined
            })
        }
        _ => Ok(JsVal::Undefined),
    }
}

/// Op 11 regex search. The reference passes the pattern to `re.search`;
/// the patterns the SDK emits are plain anchored/path patterns, matched
/// here with a deliberately small translation: literal text with `.*`
/// gaps (and escaped literals). Anything fancier falls back to a literal
/// substring search.
fn regex_find(pattern: &str, text: &str) -> Option<String> {
    // Split the pattern on unescaped `.*` into literal segments.
    let mut segments: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut chars = pattern.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some(next) => current.push(next),
                None => current.push('\\'),
            }
        } else if c == '.' && chars.peek() == Some(&'*') {
            chars.next();
            segments.push(std::mem::take(&mut current));
        } else if matches!(c, '[' | '(' | ')' | '|' | '^' | '$' | '+' | '?' | '{') {
            // Unsupported construct: plain substring of the raw pattern.
            return text.find(pattern).map(|_| pattern.to_owned());
        } else {
            current.push(c);
        }
    }
    segments.push(current);
    // Not anchored: find the first segment, then the rest in order.
    let mut pos = 0usize;
    let mut matched_end = 0usize;
    for segment in segments.iter() {
        if segment.is_empty() {
            continue;
        }
        let found = text[pos..].find(segment.as_str())? + pos;
        pos = found + segment.len();
        matched_end = pos;
    }
    let start = segments
        .iter()
        .find(|s| !s.is_empty())
        .and_then(|first| text.find(first.as_str()))
        .unwrap_or(0);
    Some(text[start..matched_end].to_string())
}

fn get_rect(element: &JsVal) -> JsVal {
    let (width, height) = obj_get(element, "style")
        .and_then(|style| obj_get(&style, "_rect"))
        .and_then(|rect| match rect {
            JsVal::Array(items) => {
                let items = items.borrow();
                if items.len() >= 2 {
                    Some((js_to_num(&items[0]), js_to_num(&items[1])))
                } else {
                    None
                }
            }
            _ => None,
        })
        .unwrap_or((24.6875, 18.0));
    object(vec![
        ("width".into(), JsVal::Num(width)),
        ("height".into(), JsVal::Num(height)),
        ("x".into(), JsVal::Num(0.0)),
        ("y".into(), JsVal::Num(0.0)),
        ("top".into(), JsVal::Num(0.0)),
        ("left".into(), JsVal::Num(0.0)),
        ("right".into(), JsVal::Num(width)),
        ("bottom".into(), JsVal::Num(height)),
    ])
}

fn make_element(tag: String) -> JsVal {
    let element = object(vec![
        ("tag".into(), JsVal::Str(tag)),
        ("style".into(), object(Vec::new())),
        ("innerText".into(), JsVal::Str(String::new())),
    ]);
    let method = |kind: BoundKind| {
        JsVal::Fn(Rc::new(FnVal::BoundMethod {
            receiver: element.clone(),
            kind,
        }))
    };
    obj_insert(
        &element,
        "getBoundingClientRect".into(),
        method(BoundKind::GetRect),
    );
    obj_insert(&element, "setAttribute".into(), method(BoundKind::Noop));
    obj_insert(&element, "appendChild".into(), method(BoundKind::Noop));
    obj_insert(&element, "removeChild".into(), method(BoundKind::Noop));
    element
}

fn make_window(user_agent: &str) -> JsVal {
    let builtin = |kind: Builtin| JsVal::Fn(Rc::new(FnVal::Builtin(kind)));
    object(vec![
        (
            "document".into(),
            object(vec![
                (
                    "location".into(),
                    JsVal::Str(
                        "https://chatgpt.com/backend-api/sentinel/frame.html?sv=20260810913b"
                            .into(),
                    ),
                ),
                ("visibilityState".into(), JsVal::Str("visible".into())),
                (
                    "body".into(),
                    object(vec![
                        ("appendChild".into(), builtin(Builtin::Noop)),
                        ("removeChild".into(), builtin(Builtin::Noop)),
                    ]),
                ),
                ("createElement".into(), builtin(Builtin::CreateElement)),
            ]),
        ),
        (
            "navigator".into(),
            object(vec![
                ("userAgent".into(), JsVal::Str(user_agent.to_string())),
                ("language".into(), JsVal::Str("en-US".into())),
                ("languages".into(), array(vec![JsVal::Str("en-US".into())])),
                ("vendor".into(), JsVal::Str("Google Inc.".into())),
                ("platform".into(), JsVal::Str("Linux x86_64".into())),
                ("deviceMemory".into(), JsVal::Num(16.0)),
                ("maxTouchPoints".into(), JsVal::Num(0.0)),
                ("hardwareConcurrency".into(), JsVal::Num(8.0)),
                ("cookieEnabled".into(), JsVal::Bool(true)),
            ]),
        ),
        (
            "localStorage".into(),
            object(vec![
                (
                    "STATSIG_LOCAL_STORAGE_INTERNAL_STORE_V4".into(),
                    JsVal::Str("{}".into()),
                ),
                (
                    "STATSIG_LOCAL_STORAGE_STABLE_ID".into(),
                    JsVal::Str(String::new()),
                ),
                ("client-correlated-secret".into(), JsVal::Str(String::new())),
                ("oai/apps/capExpiresAt".into(), JsVal::Str(String::new())),
                ("oai-did".into(), JsVal::Str(String::new())),
                (
                    "STATSIG_LOCAL_STORAGE_LOGGING_REQUEST".into(),
                    JsVal::Str(String::new()),
                ),
                (
                    "UiState.isNavigationCollapsed.1".into(),
                    JsVal::Str(String::new()),
                ),
                ("setItem".into(), builtin(Builtin::Noop)),
            ]),
        ),
        (
            "screen".into(),
            object(vec![
                ("width".into(), JsVal::Num(1600.0)),
                ("height".into(), JsVal::Num(900.0)),
                ("availWidth".into(), JsVal::Num(1600.0)),
                ("availHeight".into(), JsVal::Num(900.0)),
                ("availLeft".into(), JsVal::Num(0.0)),
                ("availTop".into(), JsVal::Num(0.0)),
                ("colorDepth".into(), JsVal::Num(24.0)),
                ("pixelDepth".into(), JsVal::Num(24.0)),
            ]),
        ),
        (
            "history".into(),
            object(vec![("length".into(), JsVal::Num(2.0))]),
        ),
        (
            "performance".into(),
            object(vec![("now".into(), builtin(Builtin::PerfNow))]),
        ),
        (
            "Math".into(),
            object(vec![("random".into(), builtin(Builtin::MathRandom))]),
        ),
        (
            "Object".into(),
            object(vec![
                ("create".into(), builtin(Builtin::ObjectCreate)),
                ("keys".into(), builtin(Builtin::ObjectKeys)),
            ]),
        ),
        (
            "Reflect".into(),
            object(vec![("set".into(), builtin(Builtin::ReflectSet))]),
        ),
    ])
}

/// Solve a sentinel turnstile challenge (`turnstile.dx` + the
/// requirements token sent to prepare as the XOR key). Returns the
/// turnstile token, or "" on any failure — matching the Python
/// `process_turnstile_new` contract.
pub(super) fn solve_turnstile(dx: &str, requirements_token: &str, user_agent: &str) -> String {
    let Some(raw) = b64decode_forgiving(dx) else {
        return String::new();
    };
    let text = String::from_utf8_lossy(&raw).into_owned();
    let Some(decoded) = xor_cipher(&text, requirements_token) else {
        return String::new();
    };
    let Ok(program) = serde_json::from_str::<Value>(&decoded) else {
        return String::new();
    };
    let Value::Array(items) = &program else {
        return String::new();
    };
    let program: Vec<JsVal> = items.iter().map(from_json).collect();
    let mut vm = Vm::new(program, requirements_token, user_agent, Vec::new());
    vm.run();
    match vm.resolved {
        Some(resolved) => STANDARD.encode(resolved.as_bytes()),
        None => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const P: &str = "gAAAAACtesttoken123";

    fn dx_of(program: &Value) -> String {
        let json = py_json_dumps(program);
        let xored = xor_cipher(&json, P).expect("xor");
        STANDARD.encode(xored.as_bytes())
    }

    // Tokens generated by gpt4free's Python turnstile_vm on the same
    // programs (2026-12); resolve is reached via an op-7 call with an
    // evaluated register argument, as real programs do.
    #[test]
    fn solves_basic_b64_program() {
        let program = serde_json::json!([[2, 100, "hello"], [19, 100], [8, 50, 3], [7, 50, 100]]);
        assert_eq!(solve_turnstile(&dx_of(&program), P, ""), "YUdWc2JHOD0=");
    }

    #[test]
    fn solves_xor_program() {
        let program = serde_json::json!([
            [2, 100, "aGVsbG8="],
            [18, 100],
            [2, 101, "key"],
            [1, 100, 101],
            [8, 50, 3],
            [7, 50, 100]
        ]);
        assert_eq!(solve_turnstile(&dx_of(&program), P, ""), "AwAVBwo=");
    }

    #[test]
    fn solves_window_probe_program() {
        let program = serde_json::json!([
            [2, 100, ""],
            [8, 101, 10],
            [2, 102, "navigator"],
            [6, 103, 101, 102],
            [2, 104, "userAgent"],
            [6, 105, 103, 104],
            [5, 100, 105],
            [2, 106, "|en-US,es-US"],
            [5, 100, 106],
            [19, 100],
            [8, 50, 3],
            [7, 50, 100]
        ]);
        assert_eq!(
            solve_turnstile(&dx_of(&program), P, "TestUA/1.0"),
            "VkdWemRGVkJMekV1TUh4bGJpMVZVeXhsY3kxVlV3PT0="
        );
    }

    #[test]
    fn solves_reenter_program() {
        let inner = serde_json::json!([[2, 200, "inner"], [19, 200], [8, 50, 3], [7, 50, 200]]);
        let program = serde_json::json!([[2, 102, dx_of(&inner)], [8, 50, 0], [7, 50, 102]]);
        assert_eq!(solve_turnstile(&dx_of(&program), P, ""), "YVc1dVpYST0=");
    }

    #[test]
    fn garbage_dx_yields_empty() {
        assert_eq!(solve_turnstile("!!!not-base64!!!", P, ""), "");
        assert_eq!(solve_turnstile("", P, ""), "");
    }
}
