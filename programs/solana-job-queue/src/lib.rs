use anchor_lang::prelude::*;

declare_id!("BJvGHPHA7gB83dgFM7XR7hXaemJrsr7z3z5PWKD7guoP");

/// Max jobs in the slot-based buffer
pub const MAX_JOBS: usize = 16;
/// Max payload bytes per job
pub const MAX_PAYLOAD: usize = 128;
/// Max string length (job_type, queue name, error)
pub const MAX_STR: usize = 32;
/// Max retries before dead-letter
pub const MAX_RETRIES: u8 = 3;
/// Stale timeout: 300 seconds (5 min) before a Processing job can be requeued
pub const STALE_TIMEOUT: i64 = 300;

// ─── Status constants (u8) ───────────────────────────────────────────────────
pub const STATUS_EMPTY: u8      = 255; // Slot is unused
pub const STATUS_PENDING: u8    = 0;
pub const STATUS_PROCESSING: u8 = 1;
pub const STATUS_COMPLETED: u8  = 2; // Reserved for future use (query history); complete_job uses EMPTY
pub const STATUS_DEAD: u8       = 3;

#[program]
pub mod solana_job_queue {
    use super::*;

    /// Initialize a new job queue.
    pub fn initialize_queue(
        ctx: Context<InitializeQueue>,
        name: [u8; MAX_STR],
        worker_authority: Pubkey,
    ) -> Result<()> {
        let queue = &mut ctx.accounts.queue.load_init()?;
        queue.authority = ctx.accounts.authority.key();
        queue.worker = worker_authority;
        queue.name = name;
        queue.count = 0;
        queue.total_enqueued = 0;
        queue.total_completed = 0;
        queue.total_failed = 0;
        queue.paused = 0;
        queue.bump = ctx.bumps.queue;

        // Mark all slots as empty
        for i in 0..MAX_JOBS {
            queue.jobs[i].status = STATUS_EMPTY;
        }

        emit!(QueueInitialized {
            queue: ctx.accounts.queue.key(),
            authority: queue.authority,
            worker: queue.worker,
        });
        Ok(())
    }

    /// Enqueue a new job. Only the queue authority can submit jobs.
    pub fn enqueue(
        ctx: Context<Enqueue>,
        job_type: [u8; MAX_STR],
        payload: [u8; MAX_PAYLOAD],
        priority: u8,
    ) -> Result<()> {
        let queue = &mut ctx.accounts.queue.load_mut()?;
        require!(queue.paused == 0, JobQueueError::QueuePaused);
        require!(queue.count < MAX_JOBS as u64, JobQueueError::QueueFull);
        require!(priority <= 10, JobQueueError::InvalidPriority);

        // Find first empty slot
        let slot = find_empty_slot(queue)?;
        let next_id = queue.total_enqueued + 1; // IDs start at 1 (0 = never assigned)
        let now = Clock::get()?.unix_timestamp;

        {
            let job = &mut queue.jobs[slot];
            job.id = next_id;
            job.job_type = job_type;
            job.payload = payload;
            job.status = STATUS_PENDING;
            job.priority = priority;
            job.enqueued_at = now;
            job.started_at = 0;
            job.completed_at = 0;
            job.retries = 0;
            job.error = [0u8; MAX_STR];
        }

        queue.count += 1;
        queue.total_enqueued += 1;

        emit!(JobEnqueued {
            queue: ctx.accounts.queue.key(),
            job_id: next_id,
            priority,
        });
        Ok(())
    }

    /// Dequeue the highest-priority pending job (FIFO on ties). Only the worker can call this.
    pub fn dequeue(ctx: Context<Dequeue>) -> Result<()> {
        let queue = &mut ctx.accounts.queue.load_mut()?;
        require!(queue.paused == 0, JobQueueError::QueuePaused);
        require!(queue.count > 0, JobQueueError::QueueEmpty);

        // Find pending job with highest priority; on tie, pick earliest enqueued (FIFO)
        let mut best_slot: Option<usize> = None;
        let mut best_priority: u8 = 0;
        let mut best_enqueued: i64 = i64::MAX;

        for i in 0..MAX_JOBS {
            if queue.jobs[i].status == STATUS_PENDING {
                let p = queue.jobs[i].priority;
                let t = queue.jobs[i].enqueued_at;
                if p > best_priority || (p == best_priority && t < best_enqueued) {
                    best_priority = p;
                    best_enqueued = t;
                    best_slot = Some(i);
                }
            }
        }

        let slot = best_slot.ok_or(JobQueueError::NoPendingJobs)?;
        queue.jobs[slot].status = STATUS_PROCESSING;
        queue.jobs[slot].started_at = Clock::get()?.unix_timestamp;
        let job_id = queue.jobs[slot].id;

        emit!(JobDequeued {
            queue: ctx.accounts.queue.key(),
            job_id,
            slot: slot as u64,
        });
        Ok(())
    }

    /// Mark a job as completed. Frees the slot immediately.
    pub fn complete_job(ctx: Context<UpdateJob>, job_id: u64) -> Result<()> {
        let queue = &mut ctx.accounts.queue.load_mut()?;
        let slot = find_slot(queue, job_id, STATUS_PROCESSING)?;

        let now = Clock::get()?.unix_timestamp;
        let started = queue.jobs[slot].started_at;

        // Free the slot
        queue.jobs[slot].status = STATUS_EMPTY;
        queue.jobs[slot].completed_at = now;
        queue.count -= 1;
        queue.total_completed += 1;

        emit!(JobCompleted {
            queue: ctx.accounts.queue.key(),
            job_id,
            duration_secs: now - started,
        });
        Ok(())
    }

    /// Fail a job — retry up to MAX_RETRIES times, then dead-letter.
    pub fn fail_job(ctx: Context<UpdateJob>, job_id: u64, error: [u8; MAX_STR]) -> Result<()> {
        let queue = &mut ctx.accounts.queue.load_mut()?;
        let slot = find_slot(queue, job_id, STATUS_PROCESSING)?;

        queue.jobs[slot].retries += 1;

        if queue.jobs[slot].retries >= MAX_RETRIES {
            // Dead-letter: mark slot as Dead, keep data for inspection, free count
            queue.jobs[slot].status = STATUS_DEAD;
            queue.jobs[slot].error = error;
            queue.count -= 1;
            queue.total_failed += 1;
            let retries = queue.jobs[slot].retries;
            emit!(JobDead {
                queue: ctx.accounts.queue.key(),
                job_id,
                retries,
            });
        } else {
            // Retry: back to pending
            queue.jobs[slot].status = STATUS_PENDING;
            queue.jobs[slot].started_at = 0;
            let attempt = queue.jobs[slot].retries;
            emit!(JobRetry {
                queue: ctx.accounts.queue.key(),
                job_id,
                attempt,
            });
        }
        Ok(())
    }

    /// Requeue stale Processing jobs (stuck > STALE_TIMEOUT seconds).
    /// Anyone can call this — it's a protocol-level garbage collection.
    pub fn requeue_stale(ctx: Context<RequeueStale>) -> Result<()> {
        let queue = &mut ctx.accounts.queue.load_mut()?;
        let now = Clock::get()?.unix_timestamp;
        let mut requeued = 0u64;

        for i in 0..MAX_JOBS {
            if queue.jobs[i].status == STATUS_PROCESSING
                && queue.jobs[i].started_at > 0
                && (now - queue.jobs[i].started_at) > STALE_TIMEOUT
            {
                queue.jobs[i].status = STATUS_PENDING;
                queue.jobs[i].started_at = 0;
                queue.jobs[i].retries += 1;

                // If max retries hit via stale timeout, dead-letter
                if queue.jobs[i].retries >= MAX_RETRIES {
                    queue.jobs[i].status = STATUS_DEAD;
                    queue.jobs[i].error = *b"stale_timeout\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0";
                    queue.count -= 1;
                    queue.total_failed += 1;
                }
                requeued += 1;
            }
        }

        emit!(StaleRequeued {
            queue: ctx.accounts.queue.key(),
            count: requeued,
        });
        Ok(())
    }

    /// Purge dead-letter jobs, freeing their slots for reuse.
    pub fn purge_dead(ctx: Context<PurgeQueue>) -> Result<()> {
        let queue = &mut ctx.accounts.queue.load_mut()?;
        let mut purged = 0u64;

        for i in 0..MAX_JOBS {
            if queue.jobs[i].status == STATUS_DEAD {
                queue.jobs[i].status = STATUS_EMPTY;
                purged += 1;
            }
        }

        emit!(DeadPurged {
            queue: ctx.accounts.queue.key(),
            count: purged,
        });
        Ok(())
    }

    /// Pause/unpause the queue. Only authority can call.
    pub fn set_paused(ctx: Context<UpdateWorker>, paused: bool) -> Result<()> {
        let queue = &mut ctx.accounts.queue.load_mut()?;
        queue.paused = if paused { 1 } else { 0 };
        emit!(QueuePaused {
            queue: ctx.accounts.queue.key(),
            paused,
        });
        Ok(())
    }

    /// Reassign the worker authority.
    pub fn update_worker(ctx: Context<UpdateWorker>, new_worker: Pubkey) -> Result<()> {
        let queue = &mut ctx.accounts.queue.load_mut()?;
        queue.worker = new_worker;
        Ok(())
    }

    /// Close the queue and recover rent. Queue must be empty (count == 0, no dead jobs).
    pub fn close_queue(ctx: Context<CloseQueue>) -> Result<()> {
        let queue = ctx.accounts.queue.load()?;
        require!(queue.count == 0, JobQueueError::QueueNotEmpty);
        // Ensure no dead-letter jobs lingering
        for i in 0..MAX_JOBS {
            require!(
                queue.jobs[i].status == STATUS_EMPTY,
                JobQueueError::QueueNotEmpty
            );
        }
        // Account will be closed by Anchor's close constraint
        Ok(())
    }
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

fn find_empty_slot(queue: &QueueState) -> Result<usize> {
    for i in 0..MAX_JOBS {
        if queue.jobs[i].status == STATUS_EMPTY {
            return Ok(i);
        }
    }
    Err(JobQueueError::QueueFull.into())
}

fn find_slot(queue: &QueueState, job_id: u64, expected_status: u8) -> Result<usize> {
    require!(job_id > 0, JobQueueError::JobNotFound); // IDs start at 1
    for i in 0..MAX_JOBS {
        if queue.jobs[i].id == job_id && queue.jobs[i].status == expected_status {
            return Ok(i);
        }
    }
    Err(JobQueueError::JobNotFound.into())
}

// ─── Accounts ────────────────────────────────────────────────────────────────

#[derive(Accounts)]
#[instruction(name: [u8; MAX_STR])]
pub struct InitializeQueue<'info> {
    #[account(
        init,
        payer = authority,
        space = 8 + std::mem::size_of::<QueueState>(),
        seeds = [b"queue", authority.key().as_ref(), &name],
        bump
    )]
    pub queue: AccountLoader<'info, QueueState>,
    #[account(mut)]
    pub authority: Signer<'info>,
    pub system_program: Program<'info, System>,
}

#[derive(Accounts)]
pub struct Enqueue<'info> {
    #[account(mut, has_one = authority @ JobQueueError::Unauthorized)]
    pub queue: AccountLoader<'info, QueueState>,
    pub authority: Signer<'info>,
}

#[derive(Accounts)]
pub struct Dequeue<'info> {
    #[account(mut, has_one = worker @ JobQueueError::Unauthorized)]
    pub queue: AccountLoader<'info, QueueState>,
    pub worker: Signer<'info>,
}

#[derive(Accounts)]
pub struct UpdateJob<'info> {
    #[account(mut, has_one = worker @ JobQueueError::Unauthorized)]
    pub queue: AccountLoader<'info, QueueState>,
    pub worker: Signer<'info>,
}

#[derive(Accounts)]
pub struct UpdateWorker<'info> {
    #[account(mut, has_one = authority @ JobQueueError::Unauthorized)]
    pub queue: AccountLoader<'info, QueueState>,
    pub authority: Signer<'info>,
}

/// Anyone can call requeue_stale — it's protocol-level GC
#[derive(Accounts)]
pub struct RequeueStale<'info> {
    #[account(mut)]
    pub queue: AccountLoader<'info, QueueState>,
}

/// Only authority can purge dead-letter jobs
#[derive(Accounts)]
pub struct PurgeQueue<'info> {
    #[account(mut, has_one = authority @ JobQueueError::Unauthorized)]
    pub queue: AccountLoader<'info, QueueState>,
    pub authority: Signer<'info>,
}

#[derive(Accounts)]
pub struct CloseQueue<'info> {
    #[account(
        mut,
        has_one = authority @ JobQueueError::Unauthorized,
        close = authority
    )]
    pub queue: AccountLoader<'info, QueueState>,
    #[account(mut)]
    pub authority: Signer<'info>,
}

// ─── State (zero_copy = no stack overflow) ───────────────────────────────────

#[account(zero_copy)]
#[repr(C)]
pub struct QueueState {
    pub authority: Pubkey,                // 32
    pub worker: Pubkey,                   // 32
    pub name: [u8; MAX_STR],             // 32
    pub count: u64,                       // 8  (active = pending + processing)
    pub total_enqueued: u64,              // 8
    pub total_completed: u64,             // 8
    pub total_failed: u64,                // 8
    pub paused: u8,                       // 1
    pub bump: u8,                         // 1
    pub _pad: [u8; 6],                    // 6 (alignment)
    pub jobs: [Job; MAX_JOBS],            // 16 * Job::SIZE
}

#[zero_copy]
#[repr(C)]
pub struct Job {
    pub id: u64,                          // 8
    pub job_type: [u8; MAX_STR],          // 32
    pub payload: [u8; MAX_PAYLOAD],       // 128
    pub error: [u8; MAX_STR],             // 32
    pub enqueued_at: i64,                 // 8
    pub started_at: i64,                  // 8
    pub completed_at: i64,                // 8
    pub status: u8,                       // 1
    pub priority: u8,                     // 1
    pub retries: u8,                      // 1
    pub _pad: [u8; 5],                    // 5 (alignment)
}

// ─── Events ──────────────────────────────────────────────────────────────────

#[event]
pub struct QueueInitialized { pub queue: Pubkey, pub authority: Pubkey, pub worker: Pubkey }

#[event]
pub struct JobEnqueued { pub queue: Pubkey, pub job_id: u64, pub priority: u8 }

#[event]
pub struct JobDequeued { pub queue: Pubkey, pub job_id: u64, pub slot: u64 }

#[event]
pub struct JobCompleted { pub queue: Pubkey, pub job_id: u64, pub duration_secs: i64 }

#[event]
pub struct JobDead { pub queue: Pubkey, pub job_id: u64, pub retries: u8 }

#[event]
pub struct JobRetry { pub queue: Pubkey, pub job_id: u64, pub attempt: u8 }

#[event]
pub struct StaleRequeued { pub queue: Pubkey, pub count: u64 }

#[event]
pub struct DeadPurged { pub queue: Pubkey, pub count: u64 }

#[event]
pub struct QueuePaused { pub queue: Pubkey, pub paused: bool }

// ─── Errors ──────────────────────────────────────────────────────────────────

#[error_code]
pub enum JobQueueError {
    #[msg("Queue is full")]
    QueueFull,
    #[msg("Queue is empty")]
    QueueEmpty,
    #[msg("No pending jobs")]
    NoPendingJobs,
    #[msg("Job not found or wrong state")]
    JobNotFound,
    #[msg("Priority must be 0-10")]
    InvalidPriority,
    #[msg("Unauthorized")]
    Unauthorized,
    #[msg("Queue is paused")]
    QueuePaused,
    #[msg("Queue must be empty to close (purge dead jobs first)")]
    QueueNotEmpty,
}
