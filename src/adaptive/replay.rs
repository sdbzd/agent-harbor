//! Offline deterministic comparison of the real Auto recovery policy against
//! static order, using synthetic fault fixtures. No network, no credentials.
use super::{AdaptiveSelection, decision::CandidatePlan};
use crate::error::GatewayError;

#[derive(Clone, Copy)]
enum Outcome { Auth, Shared, Quality, Success }
struct Case { candidates: Vec<AdaptiveSelection>, outcomes: Vec<Outcome>, budget: usize }
#[derive(Debug, PartialEq, Eq)]
struct Result { attempts: usize, success: bool }
fn candidate(provider: &str, model: &str, id: usize) -> AdaptiveSelection {
    AdaptiveSelection { provider: provider.into(), model: model.into(),
        api_key: id.to_string(), allow_paid: false, score: 0, task_kinds: vec![] }
}
fn run(case: &Case, adaptive: bool) -> Result {
    let mut plan = CandidatePlan::new(case.candidates.clone());
    let mut static_order = case.candidates.clone().into_iter();
    let mut attempts = 0;
    while attempts < case.budget {
        let selection = if adaptive { plan.next().map(|(_, c)| c) } else { static_order.next() };
        let Some(c) = selection else { break; };
        attempts += 1;
        let idx: usize = c.api_key.parse().unwrap();
        match case.outcomes[idx] {
            Outcome::Success => return Result { attempts, success: true },
            Outcome::Auth => plan.on_failure(&c, &GatewayError::AuthFailed),
            Outcome::Shared => plan.on_failure(&c, &GatewayError::http_error(429,
                r#"{"error":{"metadata":{"limit_source":"upstream_provider_shared_pool"}}}"#, None)),
            Outcome::Quality => plan.on_quality_rejection(&c),
        }
    }
    Result { attempts, success: false }
}
#[test]
fn shared_pool_replay_avoids_wasted_attempt() {
    let case = Case { candidates: vec![candidate("p","m",0),candidate("p","m",1),candidate("q","m",2)],
        outcomes: vec![Outcome::Shared,Outcome::Shared,Outcome::Success],budget:2 };
    assert_eq!(run(&case,false),Result { attempts:2,success:false });
    assert_eq!(run(&case,true),Result { attempts:2,success:true });
}
#[test]
fn quality_replay_prefers_other_deployment_without_new_attempts() {
    let case = Case { candidates: vec![candidate("p","m",0),candidate("p","m",1),candidate("q","m",2)],
        outcomes: vec![Outcome::Quality,Outcome::Quality,Outcome::Success],budget:3 };
    assert_eq!(run(&case,false),Result { attempts:3,success:true });
    assert_eq!(run(&case,true),Result { attempts:2,success:true });
}
#[test]
fn all_failed_and_zero_budget_remain_bounded() {
    let mut case = Case { candidates: vec![candidate("p","m",0),candidate("q","m",1)],
        outcomes: vec![Outcome::Auth,Outcome::Auth],budget:1 };
    assert_eq!(run(&case,true),Result { attempts:1,success:false });
    case.budget=0;
    assert_eq!(run(&case,true),Result { attempts:0,success:false });
}
