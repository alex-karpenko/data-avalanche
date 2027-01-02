//! The owner's side of a running worker and the worker's (Pipeline_Lifecycle §5). What the owner
//! asks is a state, not a queue: the last pause or resume, the last settings, a flush if one was
//! asked since the worker looked, and the drain, which stands once asked. So asking never waits,
//! whatever the worker is doing (DA-CLUS-17): a worker that retries through an outage reads
//! nothing, and a full queue would hold the owner, its lease and its shutdown with it.

use std::future::Future;
use std::sync::Arc;

use data_avalanche_config::Pipeline;
use tokio::sync::watch;

use crate::Command;

/// What the owner asked so far.
#[derive(Debug, Clone, Default)]
struct Asked {
    /// The last reload's pipeline, with how many came.
    settings: (u64, Option<Arc<Pipeline>>),
    paused: bool,
    flushes: u64,
    drain: bool,
}

/// Asks a running worker ([`Command`]). Once every clone is dropped the worker drains.
#[derive(Debug, Clone)]
pub struct Control(watch::Sender<Asked>);

impl Control {
    /// Asks `command`, which the worker takes when it next looks. Never waits; a worker that
    /// ended ignores it.
    pub fn send(&self, command: Command) {
        self.0.send_modify(|asked| match command {
            Command::Drain => asked.drain = true,
            Command::Flush => asked.flushes += 1,
            Command::Pause => asked.paused = true,
            Command::Resume => asked.paused = false,
            Command::Reconfigure(p) => {
                asked.settings = (asked.settings.0 + 1, Some(Arc::from(p)));
            }
        });
    }

    /// Waits until the worker ended.
    #[cfg(test)]
    pub async fn closed(&self) {
        self.0.closed().await;
    }
}

/// The worker's side of a [`Control`].
#[derive(Debug)]
pub(crate) struct Commands {
    asked: watch::Receiver<Asked>,
    /// What [`Self::recv`] gave out already.
    taken: Asked,
}

/// A worker's control, and the commands it reads from it.
pub(crate) fn control() -> (Control, Commands) {
    let (tx, asked) = watch::channel(Asked::default());
    let taken = Asked::default();
    (Control(tx), Commands { asked, taken })
}

impl Commands {
    /// The next thing asked and not given out yet: the settings, then the pause or the resume,
    /// the flush, the drain; `None` once the control is gone. Cancel-safe.
    pub async fn recv(&mut self) -> Option<Command> {
        loop {
            if let Some(command) = self.next() {
                return Some(command);
            }
            self.asked.changed().await.ok()?;
        }
    }

    fn next(&mut self) -> Option<Command> {
        let now = self.asked.borrow_and_update();
        let taken = &mut self.taken;
        if now.settings.0 != taken.settings.0 {
            taken.settings.0 = now.settings.0;
            let p = now
                .settings
                .1
                .as_deref()
                .expect("counted with its pipeline");
            return Some(Command::Reconfigure(Box::new(p.clone())));
        }
        if now.paused != taken.paused {
            taken.paused = now.paused;
            return Some(match now.paused {
                true => Command::Pause,
                false => Command::Resume,
            });
        }
        if now.flushes != taken.flushes {
            taken.flushes = now.flushes;
            return Some(Command::Flush);
        }
        (now.drain && !std::mem::replace(&mut taken.drain, true)).then_some(Command::Drain)
    }

    /// Whether a drain stands: asked, given out already or not, or the control is gone.
    pub fn draining(&self) -> bool {
        self.asked.has_changed().is_err() || self.asked.borrow().drain
    }

    /// What ends once the worker is asked to drain, whatever else is asked and read meanwhile.
    pub fn stopping(&self) -> Stopping {
        Stopping(self.asked.clone())
    }
}

/// See [`Commands::stopping`].
#[derive(Debug, Clone)]
pub(crate) struct Stopping(watch::Receiver<Asked>);

impl Stopping {
    /// Waits until a drain is asked, or the control is gone.
    pub fn asked(&self) -> impl Future<Output = ()> + Send + 'static {
        let mut asked = self.0.clone();
        async move {
            let _ = asked.wait_for(|a| a.drain).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::test_support::pipeline;

    /// A thousand commands nobody reads hold up no one, and the worker then does each thing once,
    /// the last of its kind (DA-CLUS-17).
    #[tokio::test]
    async fn what_is_asked_never_queues() {
        let (control, mut commands) = control();
        for n in 0..1000 {
            control.send(Command::Flush);
            control.send(Command::Pause);
            let mut p = pipeline("", "", "");
            p.name = format!("p{n}");
            control.send(Command::Reconfigure(Box::new(p)));
        }
        control.send(Command::Drain);
        match commands.recv().await {
            Some(Command::Reconfigure(p)) => assert_eq!(p.name, "p999"),
            other => panic!("{other:?}"),
        }
        assert_eq!(commands.recv().await, Some(Command::Pause));
        assert_eq!(commands.recv().await, Some(Command::Flush));
        assert_eq!(commands.recv().await, Some(Command::Drain));
        let nothing = tokio::time::timeout(Duration::from_millis(20), commands.recv()).await;
        assert!(nothing.is_err(), "{nothing:?}");
        // A pause undone before the worker looked is nothing to do; a flush after one is.
        control.send(Command::Resume);
        control.send(Command::Pause);
        control.send(Command::Flush);
        assert_eq!(commands.recv().await, Some(Command::Flush));
        drop(control);
        assert_eq!(commands.recv().await, None);
    }

    #[tokio::test]
    async fn a_drain_and_a_dropped_control_end_the_wait() {
        let (control, commands) = super::control();
        let stopping = commands.stopping();
        control.send(Command::Flush);
        let waited = tokio::time::timeout(Duration::from_millis(20), stopping.asked()).await;
        assert!(waited.is_err(), "a flush isn't a stop");
        control.send(Command::Drain);
        stopping.asked().await;
        let (control, commands) = super::control();
        drop(control);
        commands.stopping().asked().await;
    }
}
