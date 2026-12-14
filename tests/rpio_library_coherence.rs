//! RPIO journal and MAPLE-K library coherence checked against fixed timelines.

use std::collections::BTreeMap;

use trustworthiness_checker::core::Semantics;
use trustworthiness_checker::dataflow::DataflowMonitor;
use trustworthiness_checker::lang::dsrv::ast::DsrvSpecification;
use trustworthiness_checker::lang::dsrv::parser::parse_str;
use trustworthiness_checker::{Value, VarName};

const HEADER: &str = "use experimental::{modules, functions, generics, local_streams, tagged_unions, pattern_matching, newtypes}\n";

fn program(body: &str) -> DsrvSpecification {
    let source = format!("{HEADER}{body}");
    parse_str(&source).unwrap_or_else(|error| panic!("expand failed:\n{error}"))
}

fn run(spec: &DsrvSpecification, rows: &[&[(&str, Value)]]) -> Vec<BTreeMap<String, Value>> {
    let mut agreed: Option<Vec<BTreeMap<String, Value>>> = None;
    let outcome = spec.clone().check_and_elaborate();
    assert!(
        outcome.warnings().is_empty(),
        "unexpected warnings: {:?}",
        outcome.warnings()
    );
    let elaborated = outcome
        .result()
        .as_ref()
        .unwrap_or_else(|errors| panic!("{errors:?}\n{spec}"))
        .clone();
    let monitors = [
        DataflowMonitor::compile_checked(elaborated.clone()).unwrap(),
        DataflowMonitor::compile_with_semantics(elaborated, Semantics::Untimed).unwrap(),
    ];
    for mut monitor in monitors {
        let inputs = monitor.input_vars().to_vec();
        let outputs = monitor.output_vars().to_vec();
        let results = rows
            .iter()
            .map(|row| {
                let input: Vec<Value> = inputs
                    .iter()
                    .map(|name| {
                        row.iter()
                            .find(|(written, _)| VarName::from(*written) == *name)
                            .map_or(Value::NoVal, |(_, value)| value.clone())
                    })
                    .collect();
                let mut output = vec![Value::NoVal; outputs.len()];
                monitor.evaluate(&input, &mut output).unwrap();
                outputs
                    .iter()
                    .map(|name| name.name())
                    .zip(output)
                    .collect::<BTreeMap<_, _>>()
            })
            .collect::<Vec<_>>();
        match &agreed {
            Some(agreed) => assert_eq!(&results, agreed),
            None => agreed = Some(results),
        }
    }
    agreed.expect("at least one monitor")
}

fn column(results: &[BTreeMap<String, Value>], name: &str) -> Vec<Value> {
    results.iter().map(|row| row[name].clone()).collect()
}

#[test]
fn maplek_queries_distinguish_transition_evidence_from_accepted_state() {
    let spec = program(
        r#"
use rpio::maplek::{self, Episode, EpisodeStep}
use rpio::journal::{Resolved}
use std::option::{Option}
use std::time::{Instant}
newtype Domain = Unit
aux at: Instant<Domain> = std::time::instant(1.0)
aux evidence: Resolved<Int> = {ref:{store_epoch:"epoch",global_write_sequence:2,key:"plan"},value:42,written_by:Node({name:"writer"})}
aux validation: Resolved<Int> = {ref:{store_epoch:"epoch",global_write_sequence:3,key:"validation"},value:17,written_by:Node({name:"validator"})}
aux active: Episode<Int,Domain> = Active({analysis_activation:{run_id:"run",activation_id:"a1"},opened:at,since:at,last_plan_rejection:None,plan:Some({activation:{run_id:"run",activation_id:"a2"},plan:evidence,accepted:None})})
aux accepted: Episode<Int,Domain> = Active({analysis_activation:{run_id:"run",activation_id:"a1"},opened:at,since:at,last_plan_rejection:None,plan:Some({activation:{run_id:"run",activation_id:"a2"},plan:evidence,accepted:Some({legitimate_activation:{run_id:"run",activation_id:"a3"},legitimate_result:validation})})})
aux generated: EpisodeStep<Int,Domain> = Moved({from:EpisodeIdle,by:Generated({plan_activation:{run_id:"run",activation_id:"a2"},plan:evidence}),to:active})
aux validated: EpisodeStep<Int,Domain> = Moved({from:active,by:Accepted({legitimate_activation:{run_id:"run",activation_id:"a3"},legitimate_result:validation}),to:accepted})
aux rejected: EpisodeStep<Int,Domain> = Moved({from:active,by:Rejected({legitimate_activation:{run_id:"run",activation_id:"a3"},legitimate_result:validation}),to:EpisodeIdle})
aux applied: EpisodeStep<Int,Domain> = Closed({from:accepted,how:Applied({effect:evidence}),at})
aux idle: EpisodeStep<Int,Domain> = Stayed
aux idle_episode: Episode<Int,Domain> = EpisodeIdle
out correct: Bool = rpio::maplek::generated_plan(generated)==Some(evidence)
 && rpio::maplek::validation_result(validated)==Some(validation)
 && rpio::maplek::validation_result(rejected)==Some(validation)
 && rpio::maplek::applied_effect(applied)==Some(evidence)
 && rpio::maplek::pending_plan(active)==Some(evidence)
 && rpio::maplek::pending_plan(accepted)==None
 && rpio::maplek::accepted_plan(active)==None
 && rpio::maplek::accepted_plan(accepted)==Some(evidence)
 && rpio::maplek::accepted_validation(accepted)==Some(validation)
 && rpio::maplek::generated_plan(idle)==None
 && rpio::maplek::validation_result(generated)==None
 && rpio::maplek::applied_effect(validated)==None
 && rpio::maplek::pending_plan(idle_episode)==None
"#,
    );
    assert_eq!(
        column(&run(&spec, &[&[]]), "correct"),
        vec![Value::Bool(true)]
    );
}

#[test]
fn knowledge_latest_retains_writer_version_and_selected_value() {
    let spec = program(
        r#"
use rpio::journal::{self, Record, Resolved, Activation}
use rpio::journal::timing::{Observation}
use rpio::journal::knowledge::{Access}
use std::option::{Option}
use std::time
newtype Domain = Unit
type K = Union<Chosen:Int, Other:Int>
type E = Unit
type M = Unit
in tick: Int
aux activation: Activation = {run_id:"run",activation_id:"a1",producer:"Plan",role:Plan,loop:["l"],caused_by:None}
aux epoch: Str = if tick == 4 then "new" else "old"
aux seq: Int = match(tick){0->2,1->1,2->2,_->0}
aux evidence: Resolved<K> = {ref:{store_epoch:epoch,global_write_sequence:seq,key:"chosen"},value:if tick==6 then Other(99) else Chosen(tick+10),written_by:Node({name:epoch})}
// Tick 7 reads nothing: an absent Read names no version.
aux result: Option<Resolved<K>> = if tick==7 then None else Some(evidence)
aux slots: List<journal::Slot<K>> = match(result){Some(r)->[{name:"value",value:r}],_->List.filter(\s->false,[{name:"value",value:evidence}])}
aux record: Option<Record<K,E,M>> = if tick==3 || tick==5 then None else Some(Phase({position:{seq:tick+2},arrival:{journal_time:0.0},activation,step:Read({key:"chosen",value:result}),evidence:slots}))
aux observation: Observation<K,E,M,Domain> = {record:match(record){Some(r)->Some({time:std::time::instant(0.0),value:r}),None->None},clock:None}
def choose(k:K)->Option<Int> = match(k){Chosen(n)->Some(n),_->None}
aux state = rpio::journal::knowledge::latest::<choose>(observation)
aux access = rpio::journal::knowledge::last_access::<journal::Role::Plan,Access::Read,choose>(observation)
out value: Int = match(rpio::journal::knowledge::value(state.latest)){Some(n)->n,_->-1}
out sequence: Int = match(rpio::journal::knowledge::version(state.latest)){Some(v)->v.global_write_sequence,_->-1}
out writer: Str = match(state.latest){Some({written_by:Node({name}),..})->name,_->"none"}
out access_writer: Str = match(access){Some({written_by:Node({name}),..})->name,_->"none"}
out updated: Bool = state.updated
out access_value: Int = match(rpio::journal::knowledge::value(access)){Some(n)->n,_->-1}
aux nothing: Option<Resolved<Int>> = None
out absent: Bool = rpio::journal::knowledge::value(nothing)==None && rpio::journal::knowledge::version(nothing)==None
"#,
    );
    let rows: Vec<_> = (0..8).map(|n| vec![("tick", Value::Int(n))]).collect();
    let refs: Vec<_> = rows.iter().map(Vec::as_slice).collect();
    let result = run(&spec, &refs);
    assert_eq!(
        column(&result, "value"),
        [10, 10, 10, 10, 14, 14, 14, 14].map(Value::Int)
    );
    assert_eq!(
        column(&result, "sequence"),
        [2, 2, 2, 2, 0, 0, 0, 0].map(Value::Int)
    );
    assert_eq!(
        column(&result, "updated"),
        [true, false, false, false, true, false, false, false].map(Value::Bool)
    );
    assert_eq!(
        column(&result, "writer"),
        ["old", "old", "old", "old", "new", "new", "new", "new"].map(|s| Value::Str(s.into()))
    );
    assert_eq!(
        column(&result, "access_value"),
        [10, 11, 12, 12, 14, 14, 14, 14].map(Value::Int)
    );
    assert_eq!(
        column(&result, "access_writer"),
        ["old", "old", "old", "old", "new", "new", "new", "new"].map(|s| Value::Str(s.into()))
    );
    assert_eq!(column(&result, "absent"), vec![Value::Bool(true); 8]);
}

#[test]
fn record_phase_and_held_clock_times_are_distinct() {
    let spec = program(
        r#"
use rpio::journal::{self, Record, Activation, Resolved}
use rpio::journal::timing::{self, Observation}
use std::option::{Option}
use std::time::{Instant}
newtype Domain = Unit
in tick: Int
aux activation: Activation = {run_id:"e",activation_id:"a2",producer:"Plan",role:Plan,loop:["l"],caused_by:None}
aux evidence: Resolved<Int> = {ref:{store_epoch:"e",global_write_sequence:1,key:"k"},value:1,written_by:Node({name:"writer"})}
aux none: List<journal::Slot<Int>> = List.filter(\s->false,[{name:"value",value:evidence}])
def at(seq: Int, time: Float) -> journal::Position = {seq}
def arrived(time: Float) -> journal::Arrival = {journal_time:time}
aux record: Option<Record<Int,Unit,Unit>> = match(tick){
  0->Some(Phase({position:at(3,8.0),arrival:arrived(8.0),activation,step:Read({key:"k",value:Some(evidence)}),evidence:[{name:"value",value:evidence}]})),
  1->Some(Knowledge({position:at(4,9.0),arrival:arrived(9.0),version:evidence})),
  2->Some(Knowledge({position:at(5,10.0),arrival:arrived(10.0),version:evidence})),
  4->Some(Phase({position:at(6,7.0),arrival:arrived(7.0),activation,step:Read({key:"k",value:None}),evidence:none})),
  _->None,
}
aux observation: Observation<Int,Unit,Unit,Domain> = {
 record:match(record){Some(r)->Some({time:std::time::instant(rpio::journal::arrival(r).journal_time),value:r}),None->None},
 clock:if tick==3 then Some({clock:"test",time:std::time::instant(12.0),origin:"Replay"}) else None
}
aux now = rpio::journal::timing::now(observation)
aux summary = rpio::journal::timing::tick(observation)
aux expected_record: Option<Instant<Domain>> = match(tick){0->Some(std::time::instant(8.0)),1->Some(std::time::instant(9.0)),2->Some(std::time::instant(10.0)),4->Some(std::time::instant(7.0)),_->None}
aux expected_phase: Option<Instant<Domain>> = match(tick){0->Some(std::time::instant(8.0)),4->Some(std::time::instant(7.0)),_->None}
// Held "now" is the latest instant of every delivered record, Knowledge
// included, and every released clock.
aux expected_now: Option<Instant<Domain>> = match(tick){0->Some(std::time::instant(8.0)),1->Some(std::time::instant(9.0)),2->Some(std::time::instant(10.0)),3->Some(std::time::instant(12.0)),4->Some(std::time::instant(12.0)),_->None}
aux expected_previous: Option<Instant<Domain>> = if tick==0 then None else Some(std::time::instant(8.0))
out correct: Bool = rpio::journal::timing::record_time(observation)==expected_record && rpio::journal::timing::phase_time(observation)==expected_phase && now==expected_now && summary.previous_phase_time==expected_previous
out same: Bool = summary.record_time == rpio::journal::timing::record_time(observation)
"#,
    );
    let rows: Vec<_> = (0..5).map(|n| vec![("tick", Value::Int(n))]).collect();
    let refs: Vec<_> = rows.iter().map(Vec::as_slice).collect();
    let result = run(&spec, &refs);
    assert_eq!(column(&result, "correct"), vec![Value::Bool(true); 5]);
    assert_eq!(column(&result, "same"), vec![Value::Bool(true); 5]);
}

/// A second Start of an activation that is still active is reported, makes
/// the journal invalid from then on, and leaves the activation as it was.
#[test]
fn a_repeated_start_of_an_active_activation_is_reported() {
    let spec = program(
        r#"
use rpio::journal::{self, Record, Activation, Resolved}
use rpio::journal::state::{self, Finding}
use rpio::journal::timing::{self, Observation}
use std::option::{self, Option}
use std::time::{Instant}
newtype Domain = Unit
in tick: Int
def consumed(topic: Str) -> Bool = false
aux activation: Activation = {run_id:"r",activation_id:"m",producer:"Monitor",role:Monitor,loop:["l"],caused_by:None}
aux evidence: Resolved<Int> = {ref:{store_epoch:"e",global_write_sequence:1,key:"k"},value:1,written_by:Node({name:"writer"})}
aux none: List<journal::Slot<Int>> = List.filter(\s->false,[{name:"value",value:evidence}])
def arrived(time: Float) -> journal::Arrival = {journal_time:time}
aux record: Option<Record<Int,Unit,Unit>> = match(tick){
  0->Some(Phase({position:{seq:1},arrival:arrived(1.0),activation,step:Start({topic:"t",message:()}),evidence:none})),
  1->Some(Phase({position:{seq:2},arrival:arrived(2.0),activation,step:Start({topic:"t",message:()}),evidence:none})),
  2->Some(Phase({position:{seq:3},arrival:arrived(3.0),activation,step:End({outcome:Aborted({reason:Failed("stopped")})}),evidence:none})),
  3->Some(Phase({position:{seq:4},arrival:arrived(4.0),activation,step:Start({topic:"t",message:()}),evidence:none})),
  _->None,
}
aux observation: Observation<Int,Unit,Unit,Domain> = {
 record:match(record){Some(r)->Some({time:std::time::instant(rpio::journal::arrival(r).journal_time),value:r}),None->None},
 clock:None
}
aux journal = rpio::journal::state::track_unit::<consumed>(observation)
out duplicate: Bool = matches(journal.finding, Some(DuplicateStart))
out found: Bool = std::option::is_some(journal.finding)
out invalid: Bool = journal.report.invalid
out active: Int = journal.report.active_activations
out reported_at: Int = match(journal.report.diagnostic){Some(d)->d.position.seq,_->0}
"#,
    );
    let rows: Vec<_> = (0..4).map(|n| vec![("tick", Value::Int(n))]).collect();
    let refs: Vec<_> = rows.iter().map(Vec::as_slice).collect();
    let result = run(&spec, &refs);
    assert_eq!(
        column(&result, "duplicate"),
        [false, true, false, false].map(Value::Bool)
    );
    assert_eq!(column(&result, "found"), column(&result, "duplicate"));
    assert_eq!(
        column(&result, "invalid"),
        [false, true, true, true].map(Value::Bool)
    );
    // The repeated Start opens nothing; after the End the id may start again.
    assert_eq!(column(&result, "active"), [1, 1, 0, 1].map(Value::Int));
    assert_eq!(column(&result, "reported_at"), [0, 2, 2, 2].map(Value::Int));
}

#[test]
fn activation_writes_are_isolated_across_interleaved_activations() {
    let spec = program(
        r#"
use rpio::journal::{self, Record, Activation, Resolved}
use rpio::journal::timing::{self, Observation}
use rpio::journal::state::{self, ActivationWrites, Started}
use std::time::{Instant}
use std::option::{self, Option}
newtype Domain = Unit
in tick: Int
def consumed(topic: Str) -> Bool = topic == "published"
def start(s: Started<Int,Unit,Unit,ActivationWrites<Int>>) -> ActivationWrites<Int> = []
aux consumer: Activation = {run_id:"r",activation_id:"c",producer:"Plan",role:Plan,loop:["l"],
  caused_by:Some({activation:{run_id:"r",activation_id:"a"},sequence_no:1})}
aux a: Activation = {run_id:"r",activation_id:"a",producer:"Analysis",role:Analysis,loop:["l"],caused_by:None}
aux b: Activation = {run_id:"r",activation_id:"b",producer:"Analysis",role:Analysis,loop:["l"],caused_by:None}
aux startup: Resolved<Int> = {ref:{store_epoch:"e",global_write_sequence:1,key:"chosen"},value:10,written_by:Node({name:"startup"})}
aux wa1: Resolved<Int> = {ref:{store_epoch:"e",global_write_sequence:2,key:"chosen"},value:20,written_by:Activation({run_id:"r",activation_id:"a"})}
aux wb: Resolved<Int> = {ref:{store_epoch:"e",global_write_sequence:3,key:"chosen"},value:30,written_by:Activation({run_id:"r",activation_id:"b"})}
aux wa2: Resolved<Int> = {ref:{store_epoch:"e",global_write_sequence:4,key:"chosen"},value:40,written_by:Activation({run_id:"r",activation_id:"a"})}
aux none: List<journal::Slot<Int>> = List.filter(\s->false,[{name:"value",value:startup}])
aux record: Option<Record<Int,Unit,Unit>> = match(tick) {
  0 -> Some(Knowledge({position:{seq:1},arrival:{journal_time:1.0},version:startup})),
  1 -> Some(Phase({position:{seq:2},arrival:{journal_time:2.0},activation:a,step:Start({topic:"t",message:()}),evidence:none})),
  2 -> Some(Phase({position:{seq:3},arrival:{journal_time:3.0},activation:a,step:Read({key:"chosen",value:Some(startup)}),evidence:none})),
  3 -> Some(Phase({position:{seq:4},arrival:{journal_time:4.0},activation:a,step:Write({key:"chosen",value:wa1}),evidence:none})),
  4 -> Some(Phase({position:{seq:5},arrival:{journal_time:5.0},activation:b,step:Start({topic:"t",message:()}),evidence:none})),
  5 -> Some(Phase({position:{seq:6},arrival:{journal_time:6.0},activation:b,step:Write({key:"chosen",value:wb}),evidence:none})),
  6 -> Some(Phase({position:{seq:7},arrival:{journal_time:7.0},activation:a,step:Event({topic:"published",sequence_no:1,message:()}),evidence:none})),
  7 -> Some(Phase({position:{seq:8},arrival:{journal_time:8.0},activation:a,step:Write({key:"chosen",value:wa2}),evidence:none})),
  8 -> Some(Phase({position:{seq:9},arrival:{journal_time:9.0},activation:b,step:End({outcome:Aborted({reason:Failed("done")})}),evidence:none})),
  9 -> Some(Phase({position:{seq:10},arrival:{journal_time:10.0},activation:a,step:End({outcome:Aborted({reason:Failed("done")})}),evidence:none})),
  10 -> Some(Phase({position:{seq:11},arrival:{journal_time:11.0},activation:consumer,step:Start({topic:"published",message:()}),evidence:none})),
  _ -> None,
}
aux observation: Observation<Int,Unit,Unit,Domain> = {
  record:match(record){Some(r)->Some({time:std::time::instant(rpio::journal::arrival(r).journal_time),value:r}),None->None},
  clock:None
}
aux journal = rpio::journal::state::track::<start, rpio::journal::state::step_writes, consumed>(observation)
aux chosen: Option<Resolved<Int>> = match(journal.entry) {
  Some(e) -> rpio::journal::state::latest_resolved(e.context, "chosen"),
  None -> None,
}
aux expected: Option<Resolved<Int>> = match(tick) {
  3 -> Some(wa1),
  5 -> Some(wb),
  6 -> Some(wa1),
  7 -> Some(wa2),
  8 -> Some(wb),
  9 -> Some(wa2),
  _ -> None,
}
out correct: Bool = chosen == expected
// At handoff the publisher has ended and its newer write is globally visible.
// The cause must still expose the earlier version from the publication.
out snapshot: Bool = match(rpio::journal::state::cause_on(journal, "published")) {
  Some(w) -> rpio::journal::state::latest_resolved(w.context, "chosen") == Some(wa1)
          && rpio::journal::state::latest_resolved(journal.latest, "chosen") == Some(wa2),
  _ -> false,
}
"#,
    );
    let rows: Vec<_> = (0..11).map(|n| vec![("tick", Value::Int(n))]).collect();
    let refs: Vec<_> = rows.iter().map(Vec::as_slice).collect();
    let result = run(&spec, &refs);
    assert_eq!(column(&result, "correct"), vec![Value::Bool(true); 11]);
    assert_eq!(column(&result, "snapshot")[10], Value::Bool(true));
}

#[test]
fn activation_writes_can_retain_only_selected_keys() {
    let spec = program(
        r#"
use rpio::journal::{self, Record, Activation, Resolved}
use rpio::journal::timing::{Observation}
use rpio::journal::state::{self, ActivationWrites, Started, Stepped}
use std::time::{Instant}
use std::option::{Option}
use std::list
newtype Domain = Unit
in tick: Int
def consumed(topic: Str) -> Bool = false
def start(s: Started<Int,Unit,Unit,ActivationWrites<Int>>) -> ActivationWrites<Int> = []
def step(s: Stepped<Int,Unit,Unit,ActivationWrites<Int>>) -> ActivationWrites<Int> =
  rpio::journal::state::step_writes_for(s, ["chosen"])
aux a: Activation = {run_id:"r",activation_id:"a",producer:"Analysis",role:Analysis,loop:["l"],caused_by:None}
aux first: Resolved<Int> = {ref:{store_epoch:"e",global_write_sequence:1,key:"chosen"},value:10,written_by:Activation({run_id:"r",activation_id:"a"})}
aux excluded: Resolved<Int> = {ref:{store_epoch:"e",global_write_sequence:2,key:"other"},value:20,written_by:Activation({run_id:"r",activation_id:"a"})}
aux replacement: Resolved<Int> = {ref:{store_epoch:"e",global_write_sequence:3,key:"chosen"},value:30,written_by:Activation({run_id:"r",activation_id:"a"})}
aux none: List<journal::Slot<Int>> = List.filter(\s->false,[{name:"value",value:first}])
aux record: Option<Record<Int,Unit,Unit>> = match(tick) {
  0 -> Some(Phase({position:{seq:1},arrival:{journal_time:1.0},activation:a,step:Start({topic:"t",message:()}),evidence:none})),
  1 -> Some(Phase({position:{seq:2},arrival:{journal_time:2.0},activation:a,step:Write({key:"chosen",value:first}),evidence:none})),
  2 -> Some(Phase({position:{seq:3},arrival:{journal_time:3.0},activation:a,step:Write({key:"other",value:excluded}),evidence:none})),
  3 -> Some(Phase({position:{seq:4},arrival:{journal_time:4.0},activation:a,step:Read({key:"chosen",value:Some(first)}),evidence:none})),
  4 -> Some(Phase({position:{seq:5},arrival:{journal_time:5.0},activation:a,step:Write({key:"chosen",value:replacement}),evidence:none})),
  5 -> Some(Phase({position:{seq:6},arrival:{journal_time:6.0},activation:a,step:End({outcome:Aborted({reason:Failed("done")})}),evidence:none})),
  _ -> None,
}
aux observation: Observation<Int,Unit,Unit,Domain> = {
  record:match(record){Some(r)->Some({time:std::time::instant(rpio::journal::arrival(r).journal_time),value:r}),None->None},
  clock:None
}
aux journal = rpio::journal::state::track::<start,step,consumed>(observation)
aux expected: Option<Resolved<Int>> = match(tick){0->None,1->Some(first),2->Some(first),3->Some(first),_->Some(replacement)}
out retained: Bool = match(journal.entry) {
  Some(e) -> rpio::journal::state::latest_resolved(e.context, "chosen") == expected
          && rpio::journal::state::latest_resolved(e.context, "other") == None
          && List.len(e.context) == (if tick == 0 then 0 else 1)
          && std::list::contains(e.acquired, excluded) == (tick >= 2),
  None -> false,
}
out global: Bool = rpio::journal::state::latest_resolved(journal.latest, "other") == (if tick < 2 then None else Some(excluded))
"#,
    );
    let rows: Vec<_> = (0..6).map(|n| vec![("tick", Value::Int(n))]).collect();
    let refs: Vec<_> = rows.iter().map(Vec::as_slice).collect();
    let result = run(&spec, &refs);
    assert_eq!(column(&result, "retained"), vec![Value::Bool(true); 6]);
    assert_eq!(column(&result, "global"), vec![Value::Bool(true); 6]);
}
