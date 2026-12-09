use super::super::ir::*;
use super::super::*;
use super::evaluator::{EvaluationEnvironment, Evaluator};
use super::lifting::propagated_special;
use crate::core::values::operations::ListFilter;
use ecow::eco_vec;
use futures::StreamExt;
use std::{cell::RefCell, rc::Rc};

struct DataflowClosure {
    program: Rc<StreamProgram>,
    captures: Rc<RefCell<Vec<Value>>>,
    parameter_count: usize,
}

pub(in crate::dataflow) fn evaluate_function(
    func: &StreamFunction,
    context: EvaluationEnvironment<'_>,
    function: &mut Option<RuntimeFunction>,
    captures: &Rc<RefCell<Vec<Value>>>,
) -> Value {
    for (value, source) in captures.borrow_mut().iter_mut().zip(&func.capture_slots) {
        *value = context.environment_values[source.index()].clone();
    }
    let function = function.get_or_insert_with(|| {
        let display = func.display.clone();
        let closure = Rc::new(DataflowClosure {
            program: Rc::clone(&func.program),
            captures: Rc::clone(captures),
            parameter_count: func.parameters.len(),
        });
        let temporal = closure.program.requires_temporal_commit();
        let callable = Rc::clone(&closure);
        RuntimeFunction::value_factory(display, temporal, move || {
            let evaluator = RefCell::new(Evaluator::new(Rc::clone(&callable.program)));
            let closure = Rc::clone(&callable);
            Rc::new(move |args| {
                if args.len() != closure.parameter_count {
                    return Err(anyhow::anyhow!(
                        "Function expected {} arguments, got {}",
                        closure.parameter_count,
                        args.len()
                    ));
                }
                let mut values = closure.captures.borrow().clone();
                values.extend(args);
                evaluator
                    .borrow_mut()
                    .evaluate_and_commit(&values, None)
                    .map_err(anyhow::Error::from)
            })
        })
        .with_language_payload(closure)
    });
    Value::Function(function.clone())
}

struct RecursiveCall {
    program: Rc<StreamProgram>,
    environment_template: Vec<Value>,
    parameter_count: usize,
    available_frames: RefCell<Vec<CallFrame>>,
}

struct CallFrame {
    evaluator: Evaluator,
    environment_values: Vec<Value>,
}

impl RecursiveCall {
    fn new(func: &StreamFunction, context: EvaluationEnvironment<'_>) -> Self {
        let values = func
            .capture_slots
            .iter()
            .map(|source| context.environment_values[source.index()].clone())
            .collect();
        Self::with_captures(Rc::clone(&func.program), values, func.parameters.len())
    }

    fn with_captures(
        program: Rc<StreamProgram>,
        mut captures: Vec<Value>,
        parameter_count: usize,
    ) -> Self {
        captures.resize(captures.len() + parameter_count, Value::NoVal);
        Self {
            program,
            environment_template: captures,
            parameter_count,
            available_frames: RefCell::new(Vec::new()),
        }
    }

    fn new_frame(&self) -> CallFrame {
        CallFrame {
            evaluator: Evaluator::new(Rc::clone(&self.program)),
            environment_values: self.environment_template.clone(),
        }
    }
    fn call_recursive(&self, args: EcoVec<Value>) -> Result<Value, DataflowEvaluationError> {
        let recursive_call = |args| self.call_recursive(args);
        self.call_with_context(args, Some(&recursive_call))
    }

    fn call_with_context(
        &self,
        args: EcoVec<Value>,
        recursive_call: Option<&dyn Fn(EcoVec<Value>) -> Result<Value, DataflowEvaluationError>>,
    ) -> Result<Value, DataflowEvaluationError> {
        if self.parameter_count != args.len() {
            return Err(DataflowEvaluationError::FunctionApplication(
                anyhow::anyhow!(
                    "Function expected {} arguments, got {}",
                    self.parameter_count,
                    args.len()
                ),
            ));
        }

        let mut frame = self
            .available_frames
            .borrow_mut()
            .pop()
            .unwrap_or_else(|| self.new_frame());

        let parameter_start = frame.environment_values.len() - self.parameter_count;
        for (slot, value) in frame.environment_values[parameter_start..]
            .iter_mut()
            .zip(args)
        {
            *slot = value;
        }

        frame.evaluator.reset();
        let value = frame
            .evaluator
            .evaluate_and_commit(&frame.environment_values, recursive_call);
        self.available_frames.borrow_mut().push(frame);
        value
    }
}

pub(in crate::dataflow) fn evaluate_apply(
    func: Value,
    args: EcoVec<Value>,
    active_function: &mut Option<RuntimeFunction>,
    callable: &mut Option<crate::core::RuntimeFunctionValueCallable>,
) -> Result<Value, DataflowEvaluationError> {
    if let Some(value) = propagated_special(std::iter::once(&func).chain(args.iter())) {
        return Ok(value);
    }
    let Value::Function(function) = func else {
        panic!("Function application requires a function, got {}", func);
    };
    let changed = active_function
        .as_ref()
        .is_none_or(|active| !active.same_definition(&function));
    if changed {
        *callable = function.instantiate_value();
        *active_function = Some(function.clone());
    }
    if let Some(callable) = callable {
        return callable(args).map_err(function_error);
    }
    call_runtime_function_once(function, args)
}

pub(in crate::dataflow) fn evaluate_direct_apply(
    func: &StreamFunction,
    args: EcoVec<Value>,
    context: EvaluationEnvironment<'_>,
    evaluator: &mut Evaluator,
    environment_values: &mut [Value],
) -> Result<Value, DataflowEvaluationError> {
    let capture_count = func.capture_slots.len();
    debug_assert_eq!(
        environment_values.len(),
        capture_count + func.parameters.len()
    );
    debug_assert_eq!(args.len(), func.parameters.len());

    for (slot, source) in environment_values[..capture_count]
        .iter_mut()
        .zip(&func.capture_slots)
    {
        *slot = context.environment_values[source.index()].clone();
    }
    for (slot, value) in environment_values[capture_count..].iter_mut().zip(args) {
        *slot = value;
    }

    evaluator.evaluate_and_stage(environment_values)
}

pub(in crate::dataflow) fn evaluate_recursive_apply(
    func: &StreamFunction,
    args: EcoVec<Value>,
    context: EvaluationEnvironment<'_>,
) -> Result<Value, DataflowEvaluationError> {
    if let Some(value) = propagated_special(args.iter()) {
        return Ok(value);
    }

    let call = RecursiveCall::new(func, context);
    call.call_recursive(args)
}

pub(in crate::dataflow) fn evaluate_recursive_call(
    args: EcoVec<Value>,
    context: EvaluationEnvironment<'_>,
) -> Result<Value, DataflowEvaluationError> {
    if let Some(value) = propagated_special(args.iter()) {
        return Ok(value);
    }
    let recursive_call = context
        .recursive_call
        .expect("recursive self-call evaluated outside direct fix context");
    recursive_call(args)
}

pub(in crate::dataflow) fn evaluate_partial(
    func: Value,
    applied: EcoVec<Value>,
    display: EcoString,
) -> Value {
    if let Some(value) = propagated_special(std::iter::once(&func).chain(applied.iter())) {
        return value;
    }
    let Value::Function(function) = func else {
        panic!("partial requires a function, got {}", func);
    };
    if function.requires_call_site_instance() {
        panic!("temporal functions are not supported by partial application");
    }
    partial_function(function, applied, display)
}

pub(in crate::dataflow) fn evaluate_fix(func: Value, display: EcoString) -> Value {
    match func {
        Value::NoVal => Value::NoVal,
        Value::Deferred => Value::Deferred,
        Value::Function(function) => fix_function(function, display),
        other => panic!("fix requires a function, got {}", other),
    }
}

pub(in crate::dataflow) fn evaluate_list_map(
    func: Value,
    list: Value,
) -> Result<Value, DataflowEvaluationError> {
    if let Some(value) = propagated_special([&func, &list]) {
        return Ok(value);
    }
    match (func, list) {
        (Value::Function(function), _) if function.requires_call_site_instance() => {
            panic!("temporal functions are not supported by List.map")
        }
        (Value::Function(function), Value::List(values)) => {
            let mut mapped = EcoVec::with_capacity(values.len());
            for value in values {
                mapped.push(call_runtime_function_once(
                    function.clone(),
                    eco_vec![value],
                )?);
            }
            Ok(Value::List(mapped))
        }
        (func, list) => panic!(
            "List.map requires a function and list, got {} and {}",
            func, list
        ),
    }
}

pub(in crate::dataflow) fn evaluate_list_filter(
    func: Value,
    list: Value,
) -> Result<Value, DataflowEvaluationError> {
    if let Some(value) = propagated_special([&func, &list]) {
        return Ok(value);
    }
    match (func, list) {
        (Value::Function(function), _) if function.requires_call_site_instance() => {
            panic!("temporal functions are not supported by List.filter")
        }
        (Value::Function(function), Value::List(values)) => {
            let mut filter = ListFilter::new(values);
            while let Some(value) = filter.pending() {
                let keep =
                    match call_runtime_function_once(function.clone(), eco_vec![value.clone()])? {
                        Value::Bool(keep) => keep,
                        other => panic!("List.filter returned non-bool value {}", other),
                    };
                filter.decide(keep);
            }
            Ok(Value::List(filter.finish()))
        }
        (func, list) => panic!(
            "List.filter requires a function and list, got {} and {}",
            func, list
        ),
    }
}

pub(in crate::dataflow) fn evaluate_list_fold(
    func: Value,
    init: Value,
    list: Value,
) -> Result<Value, DataflowEvaluationError> {
    if let Some(value) = propagated_special([&func, &init, &list]) {
        return Ok(value);
    }
    match (func, init, list) {
        (Value::Function(function), _, _) if function.requires_call_site_instance() => {
            panic!("temporal functions are not supported by List.fold")
        }
        (Value::Function(function), mut acc, Value::List(values)) => {
            for value in values {
                acc = call_runtime_function_once(function.clone(), eco_vec![acc, value])?;
            }
            Ok(acc)
        }
        (func, _, list) => panic!(
            "List.fold requires a function and list, got {} and {}",
            func, list
        ),
    }
}

pub(in crate::dataflow) fn call_runtime_function_once(
    function: RuntimeFunction,
    args: EcoVec<Value>,
) -> Result<Value, DataflowEvaluationError> {
    if let Some(callable) = function.instantiate_value() {
        return callable(args).map_err(function_error);
    }
    if function.has_value_callable() {
        return function.call_value(args).map_err(function_error);
    }
    let mut stream = function.call(args).map_err(function_error)?;
    Ok(futures::executor::block_on(stream.next()).unwrap_or(Value::NoVal))
}

fn function_error(error: anyhow::Error) -> DataflowEvaluationError {
    error
        .downcast::<DataflowEvaluationError>()
        .unwrap_or_else(DataflowEvaluationError::FunctionApplication)
}

fn partial_function(
    function: RuntimeFunction,
    applied: EcoVec<Value>,
    display: EcoString,
) -> Value {
    let stream_function = function.clone();
    let applied_for_stream = applied.clone();
    let runtime_function = RuntimeFunction::native_value(display, move |args| {
        let mut all_args = applied.clone();
        all_args.extend(args);
        call_runtime_function_once(function.clone(), all_args).map_err(anyhow::Error::from)
    });
    if !stream_function.supports_value_calls() {
        return Value::Function(RuntimeFunction::native(
            runtime_function.display_source().clone(),
            move |args| {
                let mut all_args = applied_for_stream.clone();
                all_args.extend(args);
                stream_function.call(all_args)
            },
        ));
    }
    Value::Function(runtime_function)
}

fn fix_dataflow_closure(closure: Rc<DataflowClosure>, display: EcoString) -> RuntimeFunction {
    RuntimeFunction::native_value(display.clone(), move |args| {
        let call = RecursiveCall::with_captures(
            Rc::clone(&closure.program),
            closure.captures.borrow().clone(),
            closure.parameter_count,
        );
        let mut all_args = EcoVec::new();
        all_args.push(Value::Function(fix_dataflow_closure(
            Rc::clone(&closure),
            display.clone(),
        )));
        all_args.extend(args);
        call.call_recursive(all_args).map_err(anyhow::Error::from)
    })
}

fn fix_function(function: RuntimeFunction, display: EcoString) -> Value {
    if let Some(closure) = function.language_payload::<DataflowClosure>() {
        return Value::Function(fix_dataflow_closure(closure, display));
    }
    let slot: Rc<RefCell<Option<RuntimeFunction>>> = Rc::new(RefCell::new(None));
    let slot_for_call = slot.clone();
    let function_for_stream = function.clone();
    let slot_for_stream = slot.clone();
    let runtime_function = RuntimeFunction::native_value(display, move |args| {
        let self_function = slot_for_call
            .borrow()
            .as_ref()
            .expect("recursive function initialized")
            .clone();
        let mut all_args = EcoVec::new();
        all_args.push(Value::Function(self_function));
        all_args.extend(args);
        call_runtime_function_once(function.clone(), all_args).map_err(anyhow::Error::from)
    });
    let runtime_function = if function_for_stream.supports_value_calls() {
        runtime_function
    } else {
        RuntimeFunction::native(runtime_function.display_source().clone(), move |args| {
            let self_function = slot_for_stream
                .borrow()
                .as_ref()
                .expect("recursive function initialized")
                .clone();
            let mut all_args = EcoVec::new();
            all_args.push(Value::Function(self_function));
            all_args.extend(args);
            function_for_stream.call(all_args)
        })
    };
    *slot.borrow_mut() = Some(runtime_function.clone());
    Value::Function(runtime_function)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    type Calls = Rc<RefCell<Vec<EcoVec<Value>>>>;

    /// A function that records its arguments and returns `answers` in call order.
    fn recording(answers: impl IntoIterator<Item = anyhow::Result<Value>>) -> (Value, Calls) {
        let answers = RefCell::new(answers.into_iter().collect::<VecDeque<_>>());
        let calls = Calls::default();
        let recorded = Rc::clone(&calls);
        let function = RuntimeFunction::native_value("recording", move |args| {
            recorded.borrow_mut().push(args);
            answers
                .borrow_mut()
                .pop_front()
                .expect("the function was called more often than expected")
        });
        (Value::Function(function), calls)
    }

    fn ints(values: impl IntoIterator<Item = i64>) -> EcoVec<Value> {
        values.into_iter().map(Value::Int).collect()
    }

    fn single_arguments(values: impl IntoIterator<Item = i64>) -> Vec<EcoVec<Value>> {
        values
            .into_iter()
            .map(|value| eco_vec![Value::Int(value)])
            .collect()
    }

    #[test]
    fn list_filter_calls_every_predicate_in_order_whatever_it_keeps() {
        for (answers, kept) in [
            ([true, true, true], vec![1, 2, 3]),
            ([false, false, false], vec![]),
            ([true, false, true], vec![1, 3]),
            ([false, true, true], vec![2, 3]),
        ] {
            for shared in [false, true] {
                let (predicate, calls) = recording(answers.map(|keep| Ok(Value::Bool(keep))));
                let retained = ints([1, 2, 3]);
                let list = if shared {
                    retained.clone()
                } else {
                    ints([1, 2, 3])
                };
                assert_eq!(
                    evaluate_list_filter(predicate, Value::List(list)).unwrap(),
                    Value::List(ints(kept.clone()))
                );
                assert_eq!(*calls.borrow(), single_arguments([1, 2, 3]));
                assert_eq!(retained, ints([1, 2, 3]));
            }
        }
    }

    #[test]
    fn list_callbacks_stop_at_the_first_failing_call() {
        let (predicate, calls) = recording([
            Ok(Value::Bool(true)),
            Err(anyhow::anyhow!("predicate failed")),
        ]);
        assert!(matches!(
            evaluate_list_filter(predicate, Value::List(ints([1, 2, 3]))),
            Err(DataflowEvaluationError::FunctionApplication(_))
        ));
        assert_eq!(*calls.borrow(), single_arguments([1, 2]));

        let (function, calls) = recording([Ok(Value::Int(10)), Err(anyhow::anyhow!("failed"))]);
        assert!(matches!(
            evaluate_list_map(function, Value::List(ints([1, 2, 3]))),
            Err(DataflowEvaluationError::FunctionApplication(_))
        ));
        assert_eq!(*calls.borrow(), single_arguments([1, 2]));
    }

    #[test]
    #[should_panic(expected = "List.filter returned non-bool value")]
    fn list_filter_rejects_a_non_bool_predicate_result() {
        let (predicate, _) = recording([Ok(Value::Bool(true)), Ok(Value::NoVal)]);
        let _ = evaluate_list_filter(predicate, Value::List(ints([1, 2, 3])));
    }

    #[test]
    fn list_map_and_fold_call_in_order() {
        let (function, calls) = recording([Ok(Value::Int(10)), Ok(Value::Int(20))]);
        let retained = ints([1, 2]);
        assert_eq!(
            evaluate_list_map(function, Value::List(retained.clone())).unwrap(),
            Value::List(ints([10, 20]))
        );
        assert_eq!(*calls.borrow(), single_arguments([1, 2]));
        assert_eq!(retained, ints([1, 2]));

        let (function, calls) = recording([Ok(Value::Int(1)), Ok(Value::Int(3))]);
        assert_eq!(
            evaluate_list_fold(function, Value::Int(0), Value::List(ints([1, 2]))).unwrap(),
            Value::Int(3)
        );
        assert_eq!(
            *calls.borrow(),
            vec![
                eco_vec![Value::Int(0), Value::Int(1)],
                eco_vec![Value::Int(1), Value::Int(2)]
            ]
        );
    }

    #[test]
    fn list_callbacks_propagate_partial_operands_without_calling() {
        for (func_is_marker, list, expected) in [
            (false, Value::NoVal, Value::NoVal),
            (false, Value::Deferred, Value::Deferred),
            (true, Value::List(ints([1])), Value::NoVal),
            // Absence takes precedence over deferral.
            (true, Value::Deferred, Value::NoVal),
        ] {
            let (function, calls) = recording([]);
            let func = if func_is_marker {
                Value::NoVal
            } else {
                function
            };
            assert_eq!(
                evaluate_list_filter(func.clone(), list.clone()).unwrap(),
                expected
            );
            assert_eq!(
                evaluate_list_map(func.clone(), list.clone()).unwrap(),
                expected
            );
            assert_eq!(
                evaluate_list_fold(func, Value::Int(0), list).unwrap(),
                expected
            );
            assert!(calls.borrow().is_empty());
        }
    }
}
