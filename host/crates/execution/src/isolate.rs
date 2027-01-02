#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TaskPhase {
    Preparing,
    Prepared,
    Initializing,
    Invoking,
    Terminating,
    Terminated,
}

impl TaskPhase {
    pub fn admit_initialize(
        self,
        terminating: bool,
        initialized: bool,
    ) -> Result<(), InitializeRefusal> {
        if self != Self::Prepared {
            return Err(InitializeRefusal::Busy);
        }
        if terminating {
            return Err(InitializeRefusal::Terminating);
        }
        if initialized {
            return Err(InitializeRefusal::AlreadyInitialized);
        }
        Ok(())
    }

    pub fn can_end(self) -> bool {
        !matches!(self, Self::Preparing | Self::Terminated)
    }

    pub fn can_reserve_after_invoke(self, ending: bool, running: bool, waiting: bool) -> bool {
        self == Self::Invoking && ending && !running && !waiting
    }

    pub fn after_initialize(self, terminal: bool, ending: bool) -> InitializeCompletion {
        if self != Self::Initializing {
            // End already reserved destruction before Initialize entered.
            InitializeCompletion::Unchanged
        } else if terminal {
            InitializeCompletion::Phase(Self::Terminated)
        } else if ending {
            InitializeCompletion::ReserveDestruction
        } else {
            InitializeCompletion::Phase(Self::Prepared)
        }
    }
}

pub enum InitializeRefusal {
    Busy,
    Terminating,
    AlreadyInitialized,
}

pub enum InitializeCompletion {
    Unchanged,
    Phase(TaskPhase),
    ReserveDestruction,
}

/// Boot IDs and owner sessions distinguish independently allocated create sequences.
pub fn matches_generation(
    create_sequence: u64,
    owner_session: &str,
    boot_id: &str,
    expected_sequence: u64,
    expected_session: &str,
    expected_boot: &str,
) -> bool {
    create_sequence == expected_sequence
        && owner_session == expected_session
        && boot_id == expected_boot
}
