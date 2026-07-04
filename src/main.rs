use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Mode {
    Normal,
    Constrained,
    ReadOnly,
    EssentialOnly,
    Rejected,
}

impl Mode {
    fn admits(self) -> bool {
        self != Mode::Rejected
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Generation(u64);

#[derive(Debug)]
pub struct Rejected;

#[derive(Debug)]
pub struct Permit<K, C>
where
    K: Eq + Hash + Clone,
    C: Eq + Hash + Clone,
{
    key: K,
    capability: C,
    mode: Mode,
    generation: Generation,
    inner: Arc<Inner<K, C>>,
    active: bool,
}

impl<K, C> Permit<K, C>
where
    K: Eq + Hash + Clone,
    C: Eq + Hash + Clone,
{
    pub fn mode(&self) -> Mode {
        self.mode
    }

    pub fn generation(&self) -> Generation {
        self.generation
    }
}

impl<K, C> Drop for Permit<K, C>
where
    K: Eq + Hash + Clone,
    C: Eq + Hash + Clone,
{
    fn drop(&mut self) {
        if !self.active {
            return;
        }

        let mut state = self.inner.state.lock().unwrap();

        if let Some(scope) = state.scopes.get_mut(&(self.key.clone(), self.capability.clone())) {
            if let Some(count) = scope.inflight.get_mut(&self.generation) {
                *count -= 1;

                if *count == 0 {
                    scope.inflight.remove(&self.generation);
                }
            }
        }

        self.inner.changed.notify_all();
    }
}

#[derive(Debug)]
pub struct Bastion<K, C>
where
    K: Eq + Hash + Clone,
    C: Eq + Hash + Clone,
{
    inner: Arc<Inner<K, C>>,
}

#[derive(Debug)]
struct Inner<K, C>
where
    K: Eq + Hash + Clone,
    C: Eq + Hash + Clone,
{
    state: Mutex<State<K, C>>,
    changed: Condvar,
}

#[derive(Debug)]
struct State<K, C>
where
    K: Eq + Hash + Clone,
    C: Eq + Hash + Clone,
{
    next_generation: u64,
    scopes: HashMap<(K, C), Scope>,
}

#[derive(Debug)]
struct Scope {
    mode: Mode,
    generation: Generation,
    inflight: HashMap<Generation, usize>,
}

impl Default for Scope {
    fn default() -> Self {
        Self {
            mode: Mode::Normal,
            generation: Generation(0),
            inflight: HashMap::new(),
        }
    }
}

impl<K, C> Clone for Bastion<K, C>
where
    K: Eq + Hash + Clone,
    C: Eq + Hash + Clone,
{
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<K, C> Bastion<K, C>
where
    K: Eq + Hash + Clone,
    C: Eq + Hash + Clone,
{
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(State {
                    next_generation: 1,
                    scopes: HashMap::new(),
                }),
                changed: Condvar::new(),
            }),
        }
    }

    pub fn enter(&self, key: K, capability: C) -> Result<Permit<K, C>, Rejected> {
        let mut state = self.inner.state.lock().unwrap();
        let scope = state
            .scopes
            .entry((key.clone(), capability.clone()))
            .or_default();

        if !scope.mode.admits() {
            return Err(Rejected);
        }

        *scope.inflight.entry(scope.generation).or_insert(0) += 1;

        Ok(Permit {
            key,
            capability,
            mode: scope.mode,
            generation: scope.generation,
            inner: Arc::clone(&self.inner),
            active: true,
        })
    }

    pub fn current(&self, key: &K, capability: &C) -> Mode {
        let state = self.inner.state.lock().unwrap();

        state
            .scopes
            .get(&(key.clone(), capability.clone()))
            .map(|scope| scope.mode)
            .unwrap_or(Mode::Normal)
    }

    pub fn generation(&self, key: &K, capability: &C) -> Generation {
        let state = self.inner.state.lock().unwrap();

        state
            .scopes
            .get(&(key.clone(), capability.clone()))
            .map(|scope| scope.generation)
            .unwrap_or(Generation(0))
    }

    pub fn degrade(&self, key: K, capability: C, mode: Mode) -> Generation {
        self.set_mode(key, capability, mode)
    }

    pub fn restore(&self, key: K, capability: C, mode: Mode) -> Generation {
        self.set_mode(key, capability, mode)
    }

    pub fn degrade_and_drain(&self, key: K, capability: C, mode: Mode) -> Generation {
        let generation = self.degrade(key.clone(), capability.clone(), mode);
        self.drain_below(&key, &capability, generation);
        generation
    }

    pub fn restore_and_drain(&self, key: K, capability: C, mode: Mode) -> Generation {
        let generation = self.restore(key.clone(), capability.clone(), mode);
        self.drain_below(&key, &capability, generation);
        generation
    }

    pub fn drain_below(&self, key: &K, capability: &C, generation: Generation) {
        let mut state = self.inner.state.lock().unwrap();

        loop {
            let done = state
                .scopes
                .get(&(key.clone(), capability.clone()))
                .map(|scope| {
                    scope
                        .inflight
                        .iter()
                        .all(|(active_generation, count)| {
                            active_generation.0 >= generation.0 || *count == 0
                        })
                })
                .unwrap_or(true);

            if done {
                return;
            }

            state = self.inner.changed.wait(state).unwrap();
        }
    }

    pub fn inflight(&self, key: &K, capability: &C) -> usize {
        let state = self.inner.state.lock().unwrap();

        state
            .scopes
            .get(&(key.clone(), capability.clone()))
            .map(|scope| scope.inflight.values().sum())
            .unwrap_or(0)
    }

    fn set_mode(&self, key: K, capability: C, mode: Mode) -> Generation {
        let mut state = self.inner.state.lock().unwrap();
        let generation = Generation(state.next_generation);
        state.next_generation += 1;

        let scope = state.scopes.entry((key, capability)).or_default();
        scope.mode = mode;
        scope.generation = generation;

        self.inner.changed.notify_all();
        generation
    }
}

impl<K, C> Default for Bastion<K, C>
where
    K: Eq + Hash + Clone,
    C: Eq + Hash + Clone,
{
    fn default() -> Self {
        Self::new()
    }
}

fn serve(
    id: usize,
    bastion: Bastion<String, String>,
    tenant: String,
    capability: String,
) {
    for _ in 0..8 {
        match bastion.enter(tenant.clone(), capability.clone()) {
            Ok(permit) => {
                println!(
                    "worker {id} entered mode {:?} generation {:?}",
                    permit.mode(),
                    permit.generation()
                );

                match permit.mode() {
                    Mode::Normal => thread::sleep(Duration::from_millis(80)),
                    Mode::Constrained => thread::sleep(Duration::from_millis(50)),
                    Mode::ReadOnly => thread::sleep(Duration::from_millis(30)),
                    Mode::EssentialOnly => thread::sleep(Duration::from_millis(15)),
                    Mode::Rejected => unreachable!(),
                }
            }
            Err(_) => {
                println!("worker {id} rejected");
                thread::sleep(Duration::from_millis(40));
            }
        }

        thread::sleep(Duration::from_millis(20));
    }
}

fn main() {
    let bastion = Bastion::<String, String>::new();

    let tenant = "tenant-42".to_string();
    let capability = "search".to_string();

    let mut workers = Vec::new();

    for id in 0..4 {
        let b = bastion.clone();
        let t = tenant.clone();
        let c = capability.clone();

        workers.push(thread::spawn(move || {
            serve(id, b, t, c);
        }));
    }

    thread::sleep(Duration::from_millis(120));

    println!("controller: degrade to ReadOnly and drain old work");
    let generation = bastion.degrade_and_drain(
        tenant.clone(),
        capability.clone(),
        Mode::ReadOnly,
    );
    println!("controller: drained below {:?}", generation);

    thread::sleep(Duration::from_millis(150));

    println!("controller: reject new work");
    bastion.degrade(tenant.clone(), capability.clone(), Mode::Rejected);

    thread::sleep(Duration::from_millis(150));

    println!("controller: restore to Normal");
    bastion.restore(tenant.clone(), capability.clone(), Mode::Normal);

    for worker in workers {
        worker.join().unwrap();
    }

    println!(
        "final mode {:?}, inflight {}",
        bastion.current(&tenant, &capability),
        bastion.inflight(&tenant, &capability)
    );
}
