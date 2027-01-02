mod forward;

use crate::channel::{ChannelAdapter, ChannelKind};
use crate::core::commands::{Command, parse_incoming};
use crate::core::config::{
    AppConfig, GroupJoinAction, PeerVoiceMode, ProactiveReplyConfig, default_madoka_home,
    default_scripts_dir, default_state_dir, extract_join_answer, user_home_dir,
};
use crate::core::group_join::{GroupJoinQueue, ScheduledGroupJoin, now_unix_secs};
use crate::core::loop_guard::{GroupLoopGuard, LoopDecision, LoopGuidance, strip_at_for_user};
use crate::core::proactive::{ProactiveReplyTracker, ProactiveTriggerTicket};
use crate::core::reply::split_utf8_chunks;
use crate::core::state::{
    StateStore, chat_scope_key, is_shared_group_key, uses_shared_or_guest_storage,
};
use crate::runtime::router::{RouteAction, RouteDecision, Router, RouterInput};
use crate::runtime::{
    AgentError, AgentRequest, AgentRuntime, GuestScope, build_runtime, is_cancelled, wait_cancelled,
};
use forward::{
    BotForwardFetcher, ForwardRef, data_has_forward_content, extract_forward_ref_from_data,
    extract_xml_attr, is_view_multi_msg_xml, render_forward_refs, render_message_with_forwards,
};
use kovi::{Message, RuntimeBot, Segment};
use kovi_onebot::onebot_api::AddRequestType;
use kovi_onebot::{
    EventRegistrar as _, MessageRegistrar as _, MsgEvent, NoticeEvent, OnebotTrait as _,
    RequestEvent,
};
use serde::Deserialize;
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify, OwnedMutexGuard, watch};

const RECENT_RECALL_TTL: Duration = Duration::from_secs(300);
const SIDE_NOTE_TTL: Duration = Duration::from_secs(1800);
const MAX_SIDE_NOTES_PER_CHAT: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TurnPhase {
    Running,
    SendingReply,
}

const FAST_SUPERSEDE_WINDOW_SECS: u64 = 35;
const MAX_CONCURRENT_SIDE_BRANCHES: usize = 1;

#[derive(Debug, Clone)]
struct ActiveTurnSnapshot {
    turn_id: u64,
    sender_id: i64,
    sender_label: String,
    uses_owner_storage: bool,
    conversation_id: Option<String>,
    prompt_preview: String,
    full_prompt: String,
    is_media_placeholder: bool,
    quoted_chain: Vec<QuotedMessage>,
    incoming_img_msg_ids: Vec<i32>,
    merged_count: usize,
    started_at: Instant,
    phase: TurnPhase,
    latest_progress: Option<String>,
}

#[derive(Debug, Clone)]
struct SideBranchNote {
    sender_label: String,
    prompt_preview: String,
    reply_preview: String,
    recorded_at: Instant,
}

struct PendingQueuedBatch {
    sender_id: i64,
    full_access: bool,
    event: Option<Arc<MsgEvent>>,
    prompt: String,
    is_media_placeholder: bool,
    quoted_chain: Vec<QuotedMessage>,
    incoming_img_ids: Vec<i32>,
    merged_count: usize,
    recall_key: RecallKey,
    extra_context: Option<String>,
    cancel_rxs: Vec<watch::Receiver<bool>>,
    recall_guards: Vec<Option<ActiveRequestGuard>>,
}

struct ActiveTurnEntry {
    snapshot: ActiveTurnSnapshot,
    interrupt_tx: watch::Sender<bool>,
    background_tx: watch::Sender<bool>,
    interrupted: bool,
}

struct ChatTurnSlot {
    fg_lock: Arc<Mutex<()>>,
    active: Option<ActiveTurnEntry>,
    background_count: usize,
    active_side_branches: usize,
    queued_batches: Vec<PendingQueuedBatch>,
    side_notes: Vec<SideBranchNote>,
}

impl ChatTurnSlot {
    fn new() -> Self {
        Self {
            fg_lock: Arc::new(Mutex::new(())),
            active: None,
            background_count: 0,
            active_side_branches: 0,
            queued_batches: Vec::new(),
            side_notes: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InterruptOutcome {
    Interrupted,
    AlreadyInterrupted,
    SendingReply,
    NoActiveTurn,
    TurnMismatch,
}

struct ActiveTurnRegistry {
    next_turn_id: AtomicU64,
    slots: StdMutex<HashMap<String, ChatTurnSlot>>,
}

struct SideBranchGuard {
    registry: Arc<ActiveTurnRegistry>,
    chat_key: String,
}

impl Drop for SideBranchGuard {
    fn drop(&mut self) {
        self.registry.finish_side_branch(&self.chat_key);
    }
}

struct ActiveTurnGuard {
    registry: Arc<ActiveTurnRegistry>,
    chat_key: String,
    turn_id: u64,
    bg_rx: watch::Receiver<bool>,
}

impl Drop for ActiveTurnGuard {
    fn drop(&mut self) {
        let was_backgrounded = *self.bg_rx.borrow();
        self.registry
            .finish_turn(&self.chat_key, self.turn_id, was_backgrounded);
    }
}

impl ActiveTurnRegistry {
    fn new() -> Self {
        Self {
            next_turn_id: AtomicU64::new(1),
            slots: StdMutex::new(HashMap::new()),
        }
    }

    fn foreground_lock(&self, chat_key: &str) -> Arc<Mutex<()>> {
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let slot = map
            .entry(chat_key.to_string())
            .or_insert_with(ChatTurnSlot::new);
        Arc::clone(&slot.fg_lock)
    }

    fn snapshot(&self, chat_key: &str) -> Option<ActiveTurnSnapshot> {
        let map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        map.get(chat_key)
            .and_then(|s| s.active.as_ref())
            .map(|e| e.snapshot.clone())
    }

    fn background_count(&self, chat_key: &str) -> usize {
        let map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        map.get(chat_key).map_or(0, |s| s.background_count)
    }

    fn has_active_group(&self, group_id: i64) -> bool {
        let suffix = format!(":group:{group_id}");
        let map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        map.iter()
            .any(|(k, slot)| k.ends_with(&suffix) && slot.active.is_some())
    }

    /// Force-abort every active foreground turn (including `SendingReply` phase) and drop
    /// every queued batch belonging to `group_id`. Used when the bot is muted in that group.
    fn abort_group_turns(&self, group_id: i64) -> GroupAbortSummary {
        let suffix = format!(":group:{group_id}");
        let mut summary = GroupAbortSummary::default();
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        for (chat_key, slot) in map.iter_mut() {
            if !chat_key.ends_with(&suffix) {
                continue;
            }
            if let Some(entry) = slot.active.as_mut() {
                if !entry.interrupted {
                    entry.interrupted = true;
                    let _ = entry.interrupt_tx.send(true);
                }
                summary.had_active_foreground = true;
                if summary.interrupted_preview.is_none() {
                    summary.interrupted_preview = Some(entry.snapshot.prompt_preview.clone());
                    summary.interrupted_sender = Some(entry.snapshot.sender_label.clone());
                }
            }
            if !slot.queued_batches.is_empty() {
                summary.cancelled_queued += slot.queued_batches.len();
                slot.queued_batches.clear();
            }
        }
        summary
    }

    #[allow(clippy::too_many_arguments)]
    fn register_foreground(
        self: &Arc<Self>,
        chat_key: &str,
        sender_id: i64,
        sender_label: String,
        full_access: bool,
        conversation_id: Option<String>,
        prompt_preview: String,
        full_prompt: String,
        quoted_chain: Vec<QuotedMessage>,
        incoming_img_msg_ids: Vec<i32>,
        merged_count: usize,
    ) -> (u64, watch::Receiver<bool>, watch::Receiver<bool>, ActiveTurnGuard) {
        let turn_id = self.next_turn_id.fetch_add(1, Ordering::Relaxed);
        let (interrupt_tx, interrupt_rx) = watch::channel(false);
        let (background_tx, background_rx) = watch::channel(false);
        let is_media_placeholder = is_media_placeholder_text(&full_prompt);
        let snapshot = ActiveTurnSnapshot {
            turn_id,
            sender_id,
            sender_label,
            uses_owner_storage: full_access && !uses_shared_or_guest_storage(chat_key),
            conversation_id,
            prompt_preview,
            full_prompt,
            is_media_placeholder,
            quoted_chain,
            incoming_img_msg_ids,
            merged_count: merged_count.max(1),
            started_at: Instant::now(),
            phase: TurnPhase::Running,
            latest_progress: None,
        };
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let slot = map
            .entry(chat_key.to_string())
            .or_insert_with(ChatTurnSlot::new);
        slot.active = Some(ActiveTurnEntry {
            snapshot,
            interrupt_tx,
            background_tx,
            interrupted: false,
        });
        let guard = ActiveTurnGuard {
            registry: Arc::clone(self),
            chat_key: chat_key.to_string(),
            turn_id,
            bg_rx: background_rx.clone(),
        };
        (turn_id, interrupt_rx, background_rx, guard)
    }

    fn update_progress(&self, chat_key: &str, turn_id: u64, msg: String) {
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = map.get_mut(chat_key).and_then(|s| s.active.as_mut()) {
            if entry.snapshot.turn_id == turn_id {
                entry.snapshot.latest_progress = Some(msg);
            }
        }
    }

    fn set_phase(&self, chat_key: &str, turn_id: u64, phase: TurnPhase) {
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = map.get_mut(chat_key).and_then(|s| s.active.as_mut()) {
            if entry.snapshot.turn_id == turn_id {
                entry.snapshot.phase = phase;
            }
        }
    }

    fn try_interrupt(
        &self,
        chat_key: &str,
        expected_turn_id: Option<u64>,
    ) -> (InterruptOutcome, Option<ActiveTurnSnapshot>) {
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = map.get_mut(chat_key).and_then(|s| s.active.as_mut()) else {
            return (InterruptOutcome::NoActiveTurn, None);
        };
        if let Some(expected) = expected_turn_id {
            if entry.snapshot.turn_id != expected {
                return (InterruptOutcome::TurnMismatch, Some(entry.snapshot.clone()));
            }
        }
        if entry.snapshot.phase == TurnPhase::SendingReply {
            return (InterruptOutcome::SendingReply, Some(entry.snapshot.clone()));
        }
        if entry.interrupted {
            return (InterruptOutcome::AlreadyInterrupted, Some(entry.snapshot.clone()));
        }
        entry.interrupted = true;
        let snap = entry.snapshot.clone();
        let _ = entry.interrupt_tx.send(true);
        (InterruptOutcome::Interrupted, Some(snap))
    }

    fn try_acquire_side_branch(self: &Arc<Self>, chat_key: &str) -> Option<SideBranchGuard> {
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let slot = map
            .entry(chat_key.to_string())
            .or_insert_with(ChatTurnSlot::new);
        if slot.active_side_branches >= MAX_CONCURRENT_SIDE_BRANCHES {
            return None;
        }
        slot.active_side_branches += 1;
        Some(SideBranchGuard {
            registry: Arc::clone(self),
            chat_key: chat_key.to_string(),
        })
    }

    fn finish_side_branch(&self, chat_key: &str) {
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = map.get_mut(chat_key) {
            slot.active_side_branches = slot.active_side_branches.saturating_sub(1);
        }
    }

    /// Enqueue a waiting foreground batch, coalescing into the tail waiting batch if it belongs
    /// to the same sender so rapid messages while busy collapse into one unified follow-up turn.
    /// Returns `true` if the caller became the leader responsible for acquiring `fg_lock`.
    fn enqueue_or_coalesce_queued(&self, chat_key: &str, batch: PendingQueuedBatch) -> bool {
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let slot = map
            .entry(chat_key.to_string())
            .or_insert_with(ChatTurnSlot::new);
        if let Some(last) = slot.queued_batches.last_mut() {
            if last.sender_id == batch.sender_id && last.full_access == batch.full_access {
                let merged_prompt = merge_batch_prompts(&[
                    (last.prompt.as_str(), last.is_media_placeholder),
                    (batch.prompt.as_str(), batch.is_media_placeholder),
                ]);
                let merged_quotes = merge_batch_quotes(&[
                    last.quoted_chain.as_slice(),
                    batch.quoted_chain.as_slice(),
                ]);
                for img_id in batch.incoming_img_ids {
                    if !last.incoming_img_ids.contains(&img_id) {
                        last.incoming_img_ids.push(img_id);
                    }
                }
                last.is_media_placeholder = last.is_media_placeholder && batch.is_media_placeholder;
                last.prompt = merged_prompt;
                last.quoted_chain = merged_quotes;
                last.merged_count = last.merged_count.saturating_add(batch.merged_count.max(1));
                if batch.event.is_some() {
                    last.event = batch.event;
                }
                last.recall_key = batch.recall_key;
                if batch.extra_context.is_some() {
                    last.extra_context = match last.extra_context.take() {
                        Some(prev) => Some(format!("{prev}\n{}", batch.extra_context.unwrap())),
                        None => batch.extra_context,
                    };
                }
                last.cancel_rxs.extend(batch.cancel_rxs);
                last.recall_guards.extend(batch.recall_guards);
                return false;
            }
        }
        slot.queued_batches.push(batch);
        true
    }

    fn pop_next_queued(&self, chat_key: &str) -> Option<PendingQueuedBatch> {
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let slot = map.get_mut(chat_key)?;
        if slot.queued_batches.is_empty() {
            None
        } else {
            Some(slot.queued_batches.remove(0))
        }
    }

    fn has_queued(&self, chat_key: &str) -> bool {
        let map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        map.get(chat_key)
            .is_some_and(|slot| !slot.queued_batches.is_empty())
    }

    /// Detach the current active foreground turn into background execution and swap in
    /// a fresh unlocked foreground mutex so a new main conversation can take over immediately.
    fn detach_to_background(
        &self,
        chat_key: &str,
        expected_turn_id: Option<u64>,
    ) -> Option<(ActiveTurnSnapshot, Arc<Mutex<()>>)> {
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let slot = map.get_mut(chat_key)?;
        let entry = slot.active.as_ref()?;
        if let Some(expected) = expected_turn_id {
            if entry.snapshot.turn_id != expected {
                return None;
            }
        }
        if entry.snapshot.phase == TurnPhase::SendingReply {
            return None;
        }
        let entry = slot.active.take()?;
        let _ = entry.background_tx.send(true);
        slot.background_count = slot.background_count.saturating_add(1);
        let new_lock = Arc::new(Mutex::new(()));
        slot.fg_lock = Arc::clone(&new_lock);
        Some((entry.snapshot, new_lock))
    }

    fn finish_turn(&self, chat_key: &str, turn_id: u64, was_backgrounded: bool) {
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let Some(slot) = map.get_mut(chat_key) else {
            return;
        };
        if slot
            .active
            .as_ref()
            .is_some_and(|e| e.snapshot.turn_id == turn_id)
        {
            slot.active = None;
        } else if was_backgrounded {
            slot.background_count = slot.background_count.saturating_sub(1);
        }
    }

    fn push_side_note(
        &self,
        chat_key: &str,
        sender_label: String,
        prompt_preview: String,
        reply_preview: String,
    ) {
        let now = Instant::now();
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let slot = map
            .entry(chat_key.to_string())
            .or_insert_with(ChatTurnSlot::new);
        slot.side_notes
            .retain(|n| now.saturating_duration_since(n.recorded_at) <= SIDE_NOTE_TTL);
        slot.side_notes.push(SideBranchNote {
            sender_label,
            prompt_preview,
            reply_preview,
            recorded_at: now,
        });
        if slot.side_notes.len() > MAX_SIDE_NOTES_PER_CHAT {
            let drain = slot.side_notes.len() - MAX_SIDE_NOTES_PER_CHAT;
            slot.side_notes.drain(0..drain);
        }
    }

    fn drain_side_notes(&self, chat_key: &str) -> Vec<SideBranchNote> {
        let now = Instant::now();
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let Some(slot) = map.get_mut(chat_key) else {
            return Vec::new();
        };
        let notes = std::mem::take(&mut slot.side_notes);
        notes
            .into_iter()
            .filter(|n| now.saturating_duration_since(n.recorded_at) <= SIDE_NOTE_TTL)
            .collect()
    }
}

#[derive(Debug, Default, Clone)]
struct GroupAbortSummary {
    had_active_foreground: bool,
    interrupted_preview: Option<String>,
    interrupted_sender: Option<String>,
    cancelled_queued: usize,
}

/// SnowLuma maps QQ NT whole-group ban duration `0xFFFF_FFFF` (`4294967295`) to `i32::MAX`.
const WHOLE_GROUP_BAN_DURATION_SENTINEL: u64 = i32::MAX as u64;
const UNMUTE_SETTLE_DELAY: Duration = Duration::from_millis(1500);
const UNMUTE_EXPIRY_GRACE_SECS: u64 = 2;
const MIN_GROUP_CONTEXT_RING_CAP: usize = 24;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GroupBanKind {
    SelfBan,
    WholeGroupBan,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnmuteReason {
    ExplicitLift,
    DurationExpired,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct GroupBanNotice {
    group_id: i64,
    self_id: i64,
    operator_id: Option<i64>,
    kind: GroupBanKind,
    is_ban: bool,
    duration_secs: u64,
}

#[derive(Debug, Clone, Default)]
struct GroupMuteInterruptedInfo {
    had_active_foreground: bool,
    interrupted_preview: Option<String>,
    interrupted_sender: Option<String>,
    cancelled_queued: usize,
    cancelled_bursts: usize,
    cancelled_proactive: bool,
}

impl GroupMuteInterruptedInfo {
    fn has_meaningful_work(&self) -> bool {
        self.had_active_foreground
            || self.cancelled_queued > 0
            || self.cancelled_bursts > 0
            || self.cancelled_proactive
    }
}

#[derive(Debug, Clone)]
struct GroupUnmuteEvent {
    group_id: i64,
    kind: GroupBanKind,
    reason: UnmuteReason,
    operator_id: Option<i64>,
    muted_duration_secs: u64,
    requested_duration_secs: u64,
    interrupted: Option<GroupMuteInterruptedInfo>,
}

struct GroupMuteSlot {
    self_muted: bool,
    whole_group_muted: bool,
    self_ban_generation: u64,
    muted_at: Option<Instant>,
    last_kind: GroupBanKind,
    operator_id: Option<i64>,
    requested_duration_secs: u64,
    interrupted: Option<GroupMuteInterruptedInfo>,
    cancel_tx: watch::Sender<bool>,
}

impl GroupMuteSlot {
    fn new() -> Self {
        let (cancel_tx, _) = watch::channel(false);
        Self {
            self_muted: false,
            whole_group_muted: false,
            self_ban_generation: 0,
            muted_at: None,
            last_kind: GroupBanKind::SelfBan,
            operator_id: None,
            requested_duration_secs: 0,
            interrupted: None,
            cancel_tx,
        }
    }

    fn is_muted(&self) -> bool {
        self.self_muted || self.whole_group_muted
    }

    fn reset_unmuted_channel(&mut self) {
        let (fresh_tx, _) = watch::channel(false);
        self.cancel_tx = fresh_tx;
        self.muted_at = None;
        self.operator_id = None;
        self.requested_duration_secs = 0;
        self.interrupted = None;
    }
}

struct GroupMuteTracker {
    slots: StdMutex<HashMap<i64, GroupMuteSlot>>,
}

impl GroupMuteTracker {
    fn new() -> Self {
        Self {
            slots: StdMutex::new(HashMap::new()),
        }
    }

    fn is_muted(&self, group_id: i64) -> bool {
        let map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        map.get(&group_id).is_some_and(GroupMuteSlot::is_muted)
    }

    fn cancel_receiver(&self, group_id: i64) -> watch::Receiver<bool> {
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let slot = map.entry(group_id).or_insert_with(GroupMuteSlot::new);
        slot.cancel_tx.subscribe()
    }

    /// Record a mute event and immediately broadcast cancellation to every in-flight task
    /// subscribed to this group's mute channel.
    /// Returns `(newly_muted, self_ban_generation)`.
    fn record_ban(
        &self,
        group_id: i64,
        kind: GroupBanKind,
        operator_id: Option<i64>,
        duration_secs: u64,
        now: Instant,
    ) -> (bool, u64) {
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let slot = map.entry(group_id).or_insert_with(GroupMuteSlot::new);
        let was_muted = slot.is_muted();
        match kind {
            GroupBanKind::SelfBan => {
                slot.self_muted = true;
                slot.self_ban_generation = slot.self_ban_generation.saturating_add(1);
                slot.requested_duration_secs = duration_secs;
            }
            GroupBanKind::WholeGroupBan => {
                slot.whole_group_muted = true;
                if !slot.self_muted {
                    slot.requested_duration_secs = 0;
                }
            }
        }
        if !was_muted {
            slot.muted_at = Some(now);
            slot.interrupted = None;
        }
        slot.last_kind = kind;
        if operator_id.is_some() {
            slot.operator_id = operator_id;
        }
        let _ = slot.cancel_tx.send(true);
        (!was_muted, slot.self_ban_generation)
    }

    fn attach_interrupted_info(&self, group_id: i64, info: GroupMuteInterruptedInfo) {
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let Some(slot) = map.get_mut(&group_id) else {
            return;
        };
        if !slot.is_muted() {
            return;
        }
        let replace = match slot.interrupted.as_ref() {
            None => true,
            Some(existing) => !existing.has_meaningful_work() && info.has_meaningful_work(),
        };
        if replace {
            slot.interrupted = Some(info);
        }
    }

    /// Record an explicit unmute notice (`lift_ban`). Emits `Some(GroupUnmuteEvent)` only when
    /// the bot transitions from muted to completely unmuted.
    fn record_lift(
        &self,
        group_id: i64,
        kind: GroupBanKind,
        operator_id: Option<i64>,
        now: Instant,
    ) -> Option<GroupUnmuteEvent> {
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let slot = map.get_mut(&group_id)?;
        let was_muted = slot.is_muted();
        match kind {
            GroupBanKind::SelfBan => {
                if !slot.self_muted {
                    return None;
                }
                slot.self_muted = false;
                slot.self_ban_generation = slot.self_ban_generation.saturating_add(1);
            }
            GroupBanKind::WholeGroupBan => {
                if !slot.whole_group_muted {
                    return None;
                }
                slot.whole_group_muted = false;
            }
        }
        if !was_muted || slot.is_muted() {
            return None;
        }
        let muted_duration_secs = slot
            .muted_at
            .map(|t| now.saturating_duration_since(t).as_secs())
            .unwrap_or(0);
        let ev = GroupUnmuteEvent {
            group_id,
            kind,
            reason: UnmuteReason::ExplicitLift,
            operator_id: slot.operator_id.or(operator_id),
            muted_duration_secs,
            requested_duration_secs: slot.requested_duration_secs,
            interrupted: slot.interrupted.clone(),
        };
        slot.reset_unmuted_channel();
        Some(ev)
    }

    /// Called when the local timer for a finite self-mute expires. Guarded by
    /// `expected_generation` so explicit lifts or renewed bans never double-trigger.
    fn record_self_ban_expired(
        &self,
        group_id: i64,
        expected_generation: u64,
        now: Instant,
    ) -> Option<GroupUnmuteEvent> {
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let slot = map.get_mut(&group_id)?;
        if !slot.self_muted || slot.self_ban_generation != expected_generation {
            return None;
        }
        slot.self_muted = false;
        slot.self_ban_generation = slot.self_ban_generation.saturating_add(1);
        if slot.is_muted() {
            return None;
        }
        let muted_duration_secs = slot
            .muted_at
            .map(|t| now.saturating_duration_since(t).as_secs())
            .unwrap_or(slot.requested_duration_secs);
        let ev = GroupUnmuteEvent {
            group_id,
            kind: GroupBanKind::SelfBan,
            reason: UnmuteReason::DurationExpired,
            operator_id: slot.operator_id,
            muted_duration_secs,
            requested_duration_secs: slot.requested_duration_secs,
            interrupted: slot.interrupted.clone(),
        };
        slot.reset_unmuted_channel();
        Some(ev)
    }
}

fn parse_group_ban_notice(
    notice_type: &str,
    json: &Value,
    fallback_self_id: i64,
) -> Option<GroupBanNotice> {
    if notice_type != "group_ban" {
        return None;
    }
    let group_id = json_i64(json.get("group_id")).filter(|&g| g > 0)?;
    let user_id = json_i64(json.get("user_id")).unwrap_or(-1);
    let operator_id = json_i64(json.get("operator_id")).filter(|&u| u > 0);
    let self_id = json_i64(json.get("self_id"))
        .filter(|&u| u > 0)
        .unwrap_or(fallback_self_id);
    let duration_secs = json_i64(json.get("duration"))
        .map(|d| d.max(0) as u64)
        .unwrap_or(0);
    let sub_type = json
        .get("sub_type")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();

    let is_ban = match sub_type {
        "ban" => duration_secs > 0,
        "lift_ban" => false,
        "" => duration_secs > 0,
        _ => return None,
    };

    let kind = if user_id > 0 && self_id > 0 && user_id == self_id {
        GroupBanKind::SelfBan
    } else if user_id == 0 {
        // SnowLuma maps unresolved UIDs to 0 as well as empty targetUid (whole-group ban).
        // Whole-group ban carries sentinel duration 2147483647 (or 4294967295); ordinary
        // individual bans with unresolved targetUid have finite durations and must be ignored.
        if is_ban && duration_secs < WHOLE_GROUP_BAN_DURATION_SENTINEL {
            return None;
        }
        GroupBanKind::WholeGroupBan
    } else {
        return None;
    };

    Some(GroupBanNotice {
        group_id,
        self_id,
        operator_id,
        kind,
        is_ban,
        duration_secs,
    })
}

fn format_mute_duration_zh(secs: u64) -> String {
    if secs == 0 {
        return "几秒".to_string();
    }
    if secs < 60 {
        return format!("{secs}秒");
    }
    let days = secs / 86_400;
    let hours = (secs % 86_400) / 3_600;
    let mins = (secs % 3_600) / 60;
    let rem_secs = secs % 60;
    let mut parts = Vec::new();
    if days > 0 {
        parts.push(format!("{days}天"));
    }
    if hours > 0 {
        parts.push(format!("{hours}小时"));
    }
    if mins > 0 {
        parts.push(format!("{mins}分钟"));
    }
    if days == 0 && hours == 0 && rem_secs > 0 {
        parts.push(format!("{rem_secs}秒"));
    }
    parts.join("")
}

fn combine_any_cancel(
    mut a: watch::Receiver<bool>,
    mut b: watch::Receiver<bool>,
) -> watch::Receiver<bool> {
    let initial = is_cancelled(&a) || is_cancelled(&b);
    let (tx, rx) = watch::channel(initial);
    if initial {
        return rx;
    }
    tokio::spawn(async move {
        tokio::select! {
            biased;
            _ = tx.closed() => return,
            _ = wait_cancelled(&mut a) => {}
            _ = wait_cancelled(&mut b) => {}
        }
        let _ = tx.send(true);
    });
    rx
}

fn compact_preview(s: &str, max_chars: usize) -> String {
    let single = s.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut out: String = single.chars().take(max_chars).collect();
    if single.chars().count() > max_chars {
        out.push_str("...");
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum RecallScope {
    Group(i64),
    Private(i64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct RecallKey {
    scope: RecallScope,
    message_id: i64,
}

struct RecallTrackerInner {
    next_token: u64,
    active: HashMap<RecallKey, (u64, watch::Sender<bool>)>,
    recently_recalled: HashMap<RecallKey, Instant>,
}

struct RecallTracker {
    inner: StdMutex<RecallTrackerInner>,
}

struct ActiveRequestGuard {
    tracker: Arc<RecallTracker>,
    key: RecallKey,
    token: u64,
}

impl Drop for ActiveRequestGuard {
    fn drop(&mut self) {
        self.tracker.unregister(self.key, self.token);
    }
}

impl RecallTracker {
    fn new() -> Self {
        Self {
            inner: StdMutex::new(RecallTrackerInner {
                next_token: 1,
                active: HashMap::new(),
                recently_recalled: HashMap::new(),
            }),
        }
    }

    fn prune_expired(inner: &mut RecallTrackerInner, now: Instant) {
        inner
            .recently_recalled
            .retain(|_, ts| now.saturating_duration_since(*ts) <= RECENT_RECALL_TTL);
    }

    fn register(self: &Arc<Self>, key: RecallKey) -> (watch::Receiver<bool>, Option<ActiveRequestGuard>) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        Self::prune_expired(&mut inner, now);
        if inner.recently_recalled.contains_key(&key) {
            let (_tx, rx) = watch::channel(true);
            return (rx, None);
        }
        let token = inner.next_token;
        inner.next_token = inner.next_token.wrapping_add(1).max(1);
        let (tx, rx) = watch::channel(false);
        inner.active.insert(key, (token, tx));
        (
            rx,
            Some(ActiveRequestGuard {
                tracker: Arc::clone(self),
                key,
                token,
            }),
        )
    }

    fn mark_recalled(&self, key: RecallKey) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        Self::prune_expired(&mut inner, now);
        inner.recently_recalled.insert(key, now);
        if let Some((_, tx)) = inner.active.get(&key) {
            let _ = tx.send(true);
            true
        } else {
            false
        }
    }

    fn unregister(&self, key: RecallKey, token: u64) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner
            .active
            .get(&key)
            .is_some_and(|(cur_token, _)| *cur_token == token)
        {
            inner.active.remove(&key);
        }
    }
}

fn json_i64(val: Option<&Value>) -> Option<i64> {
    val.and_then(|v| {
        v.as_i64()
            .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
    })
}

fn recall_key_from_msg(event: &MsgEvent) -> RecallKey {
    let scope = if event.is_group() {
        RecallScope::Group(event.group_id.unwrap_or(0))
    } else {
        RecallScope::Private(event.user_id)
    };
    RecallKey {
        scope,
        message_id: i64::from(event.message_id),
    }
}

fn parse_recall_notice_fields(notice_type: &str, json: &Value) -> Option<RecallKey> {
    let message_id = json_i64(json.get("message_id"))?;
    match notice_type {
        "group_recall" => {
            let group_id = json_i64(json.get("group_id"))?;
            Some(RecallKey {
                scope: RecallScope::Group(group_id),
                message_id,
            })
        }
        "friend_recall" => {
            let user_id = json_i64(json.get("user_id"))?;
            Some(RecallKey {
                scope: RecallScope::Private(user_id),
                message_id,
            })
        }
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct BurstKey {
    chat_key: String,
    user_id: i64,
}

struct PendingAskItem {
    event: Arc<MsgEvent>,
    prompt: String,
    is_media_placeholder: bool,
    quoted_chain: Vec<QuotedMessage>,
    incoming_has_images: bool,
    recall_key: RecallKey,
    cancel_rx: watch::Receiver<bool>,
    _recall_guard: Option<ActiveRequestGuard>,
}

struct BurstSlot {
    items: Vec<PendingAskItem>,
    first_at: Instant,
    deadline: Instant,
    notify: Arc<Notify>,
    worker_active: bool,
}

#[derive(Debug, Clone)]
struct GroupContextEntry {
    seq: u64,
    message_id: i64,
    time_secs: i64,
    sender_id: i64,
    sender_name: String,
    reply_hint: Option<String>,
    text: String,
    triggered_by_chat_key: Option<String>,
}

#[derive(Debug, Default)]
struct GroupContextSnapshot {
    entries: Vec<GroupContextEntry>,
    up_to_seq: u64,
    truncated_count: usize,
}

#[derive(Default)]
struct GroupContextInner {
    next_seq: u64,
    groups: HashMap<i64, VecDeque<GroupContextEntry>>,
    cursors: HashMap<String, u64>,
}

struct GroupContextBuffer {
    inner: StdMutex<GroupContextInner>,
}

impl GroupContextBuffer {
    fn new() -> Self {
        Self {
            inner: StdMutex::new(GroupContextInner::default()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn record(
        &self,
        group_id: i64,
        cap: usize,
        message_id: i64,
        time_secs: i64,
        sender_id: i64,
        sender_name: String,
        reply_hint: Option<String>,
        text: String,
        triggered_by_chat_key: Option<String>,
    ) {
        if text.trim().is_empty() || cap == 0 {
            return;
        }
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.next_seq = inner.next_seq.saturating_add(1);
        let seq = inner.next_seq;
        let queue = inner.groups.entry(group_id).or_default();
        if queue.iter().any(|e| e.message_id == message_id) {
            return;
        }
        queue.push_back(GroupContextEntry {
            seq,
            message_id,
            time_secs,
            sender_id,
            sender_name,
            reply_hint,
            text,
            triggered_by_chat_key,
        });
        while queue.len() > cap {
            queue.pop_front();
        }
    }

    fn remove_message(&self, group_id: i64, message_id: i64) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(queue) = inner.groups.get_mut(&group_id) else {
            return false;
        };
        let before = queue.len();
        queue.retain(|e| e.message_id != message_id);
        queue.len() < before
    }

    fn peek_unseen(
        &self,
        group_id: i64,
        chat_key: &str,
        ignore_cursor: bool,
        limit: usize,
        max_chars: usize,
        exclude_msg_id: i64,
    ) -> GroupContextSnapshot {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let since_seq = if ignore_cursor {
            0
        } else {
            inner.cursors.get(chat_key).copied().unwrap_or(0)
        };
        let Some(queue) = inner.groups.get(&group_id) else {
            return GroupContextSnapshot {
                entries: Vec::new(),
                up_to_seq: since_seq,
                truncated_count: 0,
            };
        };
        let up_to_seq = queue.back().map(|e| e.seq).unwrap_or(since_seq);
        if limit == 0 {
            return GroupContextSnapshot {
                entries: Vec::new(),
                up_to_seq,
                truncated_count: 0,
            };
        }
        let candidates: Vec<&GroupContextEntry> = queue
            .iter()
            .filter(|e| {
                e.seq > since_seq
                    && e.message_id != exclude_msg_id
                    && e.triggered_by_chat_key.as_deref() != Some(chat_key)
            })
            .collect();
        if candidates.is_empty() {
            return GroupContextSnapshot {
                entries: Vec::new(),
                up_to_seq,
                truncated_count: 0,
            };
        }
        let total_candidates = candidates.len();
        let start = total_candidates.saturating_sub(limit);
        let limited = &candidates[start..];
        let mut truncated_count = start;

        let mut selected_rev: Vec<GroupContextEntry> = Vec::with_capacity(limited.len());
        let mut used_chars = 0usize;
        for entry in limited.iter().rev() {
            let line_chars = format_group_context_line(entry).chars().count();
            if max_chars > 0 && !selected_rev.is_empty() && used_chars + line_chars > max_chars {
                truncated_count += 1;
                continue;
            }
            used_chars += line_chars;
            selected_rev.push((*entry).clone());
        }
        selected_rev.reverse();

        GroupContextSnapshot {
            entries: selected_rev,
            up_to_seq,
            truncated_count,
        }
    }

    fn mark_seen(&self, chat_key: &str, up_to_seq: u64) {
        if up_to_seq == 0 {
            return;
        }
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let slot = inner.cursors.entry(chat_key.to_string()).or_insert(0);
        if up_to_seq > *slot {
            *slot = up_to_seq;
        }
    }

    fn recent_messages(&self, group_id: i64, limit: usize) -> Vec<GroupContextEntry> {
        if limit == 0 {
            return Vec::new();
        }
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(queue) = inner.groups.get(&group_id) else {
            return Vec::new();
        };
        let skip = queue.len().saturating_sub(limit);
        queue.iter().skip(skip).cloned().collect()
    }
}

fn format_hhmm_cst(time_secs: i64) -> Option<String> {
    if time_secs <= 0 {
        return None;
    }
    let secs_in_day = (time_secs + 8 * 3600).rem_euclid(86400);
    let hour = secs_in_day / 3600;
    let minute = (secs_in_day % 3600) / 60;
    Some(format!("{hour:02}:{minute:02}"))
}

fn format_group_context_line(entry: &GroupContextEntry) -> String {
    let time_part = match format_hhmm_cst(entry.time_secs) {
        Some(hhmm) => format!("[{hhmm}] "),
        None => String::new(),
    };
    let reply_part = match entry.reply_hint.as_deref() {
        Some(hint) if !hint.is_empty() => format!(" [回复 {hint}]"),
        _ => String::new(),
    };
    format!(
        "- {time_part}{}({}){reply_part}: {}\n",
        entry.sender_name, entry.sender_id, entry.text
    )
}

fn format_group_context_block(snap: &GroupContextSnapshot, incremental: bool) -> Option<String> {
    if snap.entries.is_empty() {
        return None;
    }
    let mut out = String::new();
    let base_header = if incremental {
        "[本群近期未@你的群聊上下文（自上次对话以来，供理解当前话题，无需逐条回复"
    } else {
        "[本群近期群聊上下文（供理解当前话题，无需逐条回复"
    };
    out.push_str(base_header);
    if snap.truncated_count > 0 {
        out.push_str(&format!("；更早另有 {} 条已省略", snap.truncated_count));
    }
    out.push_str("）：\n");
    for entry in &snap.entries {
        out.push_str(&format_group_context_line(entry));
    }
    out.push_str("]\n");
    Some(out)
}

fn summarize_group_context_text(event: &MsgEvent, incoming: &IncomingParsed) -> String {
    let mut parts: Vec<String> = Vec::new();
    let trimmed = incoming.text.trim();
    if !trimmed.is_empty() {
        let body = compact_preview(trimmed, 200);
        if incoming.is_at_bot {
            parts.push(format!("@我 {body}"));
        } else {
            parts.push(body);
        }
    } else if incoming.is_at_bot {
        parts.push("@我".to_string());
    }
    if incoming.has_images {
        parts.push("[图片]".to_string());
    }
    if incoming.has_videos {
        parts.push("[视频]".to_string());
    }
    if incoming.has_records {
        parts.push("[语音]".to_string());
    }
    if !incoming.forward_refs.is_empty() {
        parts.push("[合并转发]".to_string());
    }
    if parts.is_empty() {
        for seg in event.message.iter() {
            match seg.kind.as_str() {
                "json" | "xml" => {
                    parts.push("[卡片消息]".to_string());
                    break;
                }
                "video" => {
                    parts.push("[视频]".to_string());
                    break;
                }
                "record" => {
                    parts.push("[语音]".to_string());
                    break;
                }
                "file" => {
                    parts.push("[文件]".to_string());
                    break;
                }
                "face" | "mface" => {
                    parts.push("[表情]".to_string());
                    break;
                }
                _ => {}
            }
        }
    }
    parts.join(" ")
}

struct AppCtx {
    cfg: AppConfig,
    runner: Arc<dyn AgentRuntime>,
    router: Router,
    state: Mutex<StateStore>,
    recalls: Arc<RecallTracker>,
    bursts: StdMutex<HashMap<BurstKey, BurstSlot>>,
    active_turns: Arc<ActiveTurnRegistry>,
    recent_friend_comments: StdMutex<HashMap<i64, (String, Instant)>>,
    notified_first_private: StdMutex<HashSet<i64>>,
    group_join_queue: StdMutex<GroupJoinQueue>,
    group_context: GroupContextBuffer,
    loop_guard: GroupLoopGuard,
    proactive: Arc<ProactiveReplyTracker>,
    group_mutes: Arc<GroupMuteTracker>,
}

static CTX: OnceLock<Arc<AppCtx>> = OnceLock::new();

mod agy_plugin {
    use super::*;
    use kovi::PluginBuilder as plugin;

    pub fn build_plugin() -> kovi::plugin::Plugin {
        kovi::plugin::Plugin::new(
            env!("CARGO_PKG_NAME"),
            env!("CARGO_PKG_VERSION"),
            Arc::new(|| {
                Box::pin(async {
                    let bot = plugin::get_runtime_bot();
                    let bot_for_msg = Arc::clone(&bot);
                    plugin::on_msg(move |event: Arc<MsgEvent>| {
                        let bot = Arc::clone(&bot_for_msg);
                        async move {
                            let Some(ctx) = CTX.get().cloned() else {
                                return;
                            };
                            handle_message(ctx, bot, event).await;
                        }
                    });
                    let bot_for_notice = Arc::clone(&bot);
                    plugin::on_notice(move |event: Arc<NoticeEvent>| {
                        let bot = Arc::clone(&bot_for_notice);
                        async move {
                            let Some(ctx) = CTX.get().cloned() else {
                                return;
                            };
                            handle_notice(ctx, bot, event);
                        }
                    });
                    let bot_for_req = Arc::clone(&bot);
                    plugin::on_request(move |event: Arc<RequestEvent>| {
                        let bot = Arc::clone(&bot_for_req);
                        async move {
                            let Some(ctx) = CTX.get().cloned() else {
                                return;
                            };
                            handle_request(ctx, bot, event).await;
                        }
                    });
                    if let Some(ctx) = CTX.get().cloned() {
                        tokio::spawn(wakeup_inbox_loop(Arc::clone(&ctx), Arc::clone(&bot)));
                        tokio::spawn(group_join_scheduler_loop(ctx, Arc::clone(&bot)));
                    }
                })
            }),
        )
    }
}

struct IncomingParsed {
    is_at_bot: bool,
    reply_msg_id: Option<i32>,
    has_images: bool,
    has_videos: bool,
    has_files: bool,
    has_records: bool,
    text: String,
    forward_refs: Vec<ForwardRef>,
}

impl IncomingParsed {
    fn has_direct_visual_media(&self) -> bool {
        self.has_images || self.has_videos || self.has_files || self.has_records
    }
}

#[derive(Debug, Clone)]
struct QuotedMessage {
    msg_id: Option<i32>,
    reply_msg_id: Option<i32>,
    sender_id: Option<i64>,
    sender_name: String,
    text: String,
    has_images: bool,
    has_videos: bool,
    has_files: bool,
    has_records: bool,
    has_forward_visual_media: bool,
    raw_data: Option<Value>,
}

impl QuotedMessage {
    fn has_visual_media(&self) -> bool {
        self.has_images
            || self.has_videos
            || self.has_files
            || self.has_records
            || self.has_forward_visual_media
    }
}

fn is_media_placeholder_text(s: &str) -> bool {
    matches!(s.trim(), "[图片]" | "[视频]" | "[文件]" | "[语音]")
}

fn expanded_forward_has_visual_media(expanded: &str) -> bool {
    expanded.contains("[图片")
        || expanded.contains("[视频]")
        || expanded.contains("[文件")
        || expanded.contains("[语音]")
}

pub(crate) fn format_face_segment(data: &Value) -> String {
    let raw_text = data
        .get("text")
        .and_then(|v| v.as_str())
        .or_else(|| data.get("summary").and_then(|v| v.as_str()))
        .or_else(|| {
            data.get("raw")
                .and_then(|r| r.get("faceText"))
                .and_then(|v| v.as_str())
        })
        .map(|s| s.trim().trim_start_matches('/').trim())
        .filter(|s| !s.is_empty());
    let is_super = data.get("resultId").is_some();
    let label = if is_super { "大表情" } else { "表情" };
    if let Some(desc) = raw_text {
        return format!("[{label}:{desc}]");
    }
    let fid = data.get("id").and_then(|v| {
        v.as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| v.as_i64().map(|n| n.to_string()))
    });
    if let Some(id) = fid {
        format!("[{label}:{id}]")
    } else {
        format!("[{label}]")
    }
}

pub(crate) fn format_mface_segment(data: &Value) -> String {
    let desc = data
        .get("summary")
        .and_then(|v| v.as_str())
        .or_else(|| data.get("text").and_then(|v| v.as_str()))
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(s) = desc {
        format!("[表情:{s}]")
    } else {
        "[大表情]".to_string()
    }
}

fn parse_incoming_segments(event: &MsgEvent) -> IncomingParsed {
    let self_id_str = event.self_id.to_string();
    let mut is_at_bot = false;
    let mut reply_msg_id = None;
    let mut has_images = false;
    let mut has_videos = false;
    let mut has_files = false;
    let mut has_records = false;
    let mut text = String::new();
    let mut forward_refs = Vec::new();

    for seg in event.message.iter() {
        if seg.kind == "reply" {
            if reply_msg_id.is_none() {
                reply_msg_id = seg.data.get("id").and_then(|v| {
                    v.as_i64()
                        .and_then(|n| i32::try_from(n).ok())
                        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i32>().ok()))
                });
            }
        } else if seg.kind == "at" {
            let qq = seg.data.get("qq").and_then(|v| {
                v.as_str()
                    .map(|s| s.to_string())
                    .or_else(|| v.as_i64().map(|n| n.to_string()))
            });
            if qq.as_deref() == Some(self_id_str.as_str()) {
                is_at_bot = true;
            } else if let Some(other_qq) = qq {
                text.push_str(&format!("[at:{other_qq}] "));
            }
        } else if seg.kind == "image" {
            has_images = true;
        } else if seg.kind == "video" {
            has_videos = true;
        } else if seg.kind == "file" {
            has_files = true;
        } else if seg.kind == "record" {
            has_records = true;
        } else if seg.kind == "text" {
            if let Some(t) = seg.data.get("text").and_then(|v| v.as_str()) {
                text.push_str(t);
            }
        } else if seg.kind == "face" {
            text.push_str(&format_face_segment(&seg.data));
        } else if seg.kind == "mface" {
            text.push_str(&format_mface_segment(&seg.data));
        } else if seg.kind == "forward" {
            if let Some(fref) = extract_forward_ref_from_data(&seg.data) {
                forward_refs.push(fref);
            }
        } else if seg.kind == "xml" {
            if let Some(xml) = seg.data.get("data").and_then(|v| v.as_str()) {
                if is_view_multi_msg_xml(xml) {
                    if let Some(id) = extract_xml_attr(xml, "m_resid")
                        .filter(|s| !s.is_empty())
                        .or_else(|| extract_xml_attr(xml, "m_fileName").filter(|s| !s.is_empty()))
                    {
                        forward_refs.push(ForwardRef::Id(id));
                    }
                }
            }
        }
    }

    if text.is_empty() {
        if let Some(raw) = event.borrow_text() {
            text = raw.to_string();
        }
    }
    if text.as_bytes().contains(&0) {
        text = text.replace('\0', "");
    }

    IncomingParsed {
        is_at_bot,
        reply_msg_id,
        has_images,
        has_videos,
        has_files,
        has_records,
        text,
        forward_refs,
    }
}

fn extract_quoted_text(data: &Value) -> String {
    let mut out = String::new();
    if let Some(arr) = data.get("message").and_then(|v| v.as_array()) {
        for seg in arr {
            let kind = seg.get("type").and_then(|v| v.as_str()).unwrap_or("");
            let sdata = seg.get("data");
            match kind {
                "text" => {
                    if let Some(t) = sdata.and_then(|d| d.get("text")).and_then(|v| v.as_str()) {
                        out.push_str(t);
                    }
                }
                "at" => {
                    let qq = sdata.and_then(|d| d.get("qq")).and_then(|v| {
                        v.as_str()
                            .map(|s| s.to_string())
                            .or_else(|| v.as_i64().map(|n| n.to_string()))
                    });
                    if let Some(q) = qq {
                        out.push_str(&format!("[at:{q}] "));
                    }
                }
                "image" => out.push_str("[图片]"),
                "record" => out.push_str("[语音]"),
                "video" => out.push_str("[视频]"),
                "file" => out.push_str("[文件]"),
                "forward" => out.push_str("[合并转发]"),
                "face" => out.push_str(&format_face_segment(sdata.unwrap_or(&Value::Null))),
                "mface" => out.push_str(&format_mface_segment(sdata.unwrap_or(&Value::Null))),
                _ => {}
            }
        }
    } else if let Some(s) = data.get("message").and_then(|v| v.as_str()) {
        out.push_str(s);
    }

    let trimmed = out.trim();
    let final_text = if trimmed.is_empty() {
        data.get("raw_message")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .unwrap_or("")
    } else {
        trimmed
    };

    let mut clipped: String = final_text
        .chars()
        .filter(|&c| c != '\0')
        .take(800)
        .collect();
    if final_text.chars().filter(|&c| c != '\0').count() > 800 {
        clipped.push_str("...");
    }
    clipped
}

fn parse_quoted_from_data(data: &Value) -> Option<QuotedMessage> {
    if data.is_null() {
        return None;
    }
    let sender = data.get("sender");
    let sender_id = sender
        .and_then(|s| s.get("user_id"))
        .and_then(|v| v.as_i64())
        .or_else(|| data.get("user_id").and_then(|v| v.as_i64()));

    let sender_name = sender
        .and_then(|s| s.get("card"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            sender
                .and_then(|s| s.get("nickname"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .map(str::to_string)
        .or_else(|| sender_id.map(|id| id.to_string()))
        .unwrap_or_else(|| "未知用户".to_string());

    let msg_id = json_i64(data.get("message_id")).and_then(|n| i32::try_from(n).ok());
    let reply_msg_id = data
        .get("message")
        .and_then(|v| v.as_array())
        .and_then(|arr| {
            arr.iter().find_map(|seg| {
                if seg.get("type").and_then(|v| v.as_str()) == Some("reply") {
                    json_i64(seg.get("data").and_then(|d| d.get("id")))
                        .and_then(|n| i32::try_from(n).ok())
                } else {
                    None
                }
            })
        });
    let has_images = data
        .get("message")
        .and_then(|v| v.as_array())
        .is_some_and(|arr| {
            arr.iter()
                .any(|seg| seg.get("type").and_then(|v| v.as_str()) == Some("image"))
        });
    let has_videos = data
        .get("message")
        .and_then(|v| v.as_array())
        .is_some_and(|arr| {
            arr.iter()
                .any(|seg| seg.get("type").and_then(|v| v.as_str()) == Some("video"))
        });
    let has_files = data
        .get("message")
        .and_then(|v| v.as_array())
        .is_some_and(|arr| {
            arr.iter()
                .any(|seg| seg.get("type").and_then(|v| v.as_str()) == Some("file"))
        });
    let has_records = data
        .get("message")
        .and_then(|v| v.as_array())
        .is_some_and(|arr| {
            arr.iter()
                .any(|seg| seg.get("type").and_then(|v| v.as_str()) == Some("record"))
        });
    let text = extract_quoted_text(data);
    Some(QuotedMessage {
        msg_id,
        reply_msg_id,
        sender_id,
        sender_name,
        text,
        has_images,
        has_videos,
        has_files,
        has_records,
        has_forward_visual_media: false,
        raw_data: Some(data.clone()),
    })
}

async fn expand_quoted_forwards(bot: &RuntimeBot, quoted: &mut QuotedMessage) {
    let Some(ref raw) = quoted.raw_data else {
        return;
    };
    if !data_has_forward_content(raw) {
        return;
    }
    let fetcher = BotForwardFetcher(bot);
    let (expanded, has_fwd) = render_message_with_forwards(raw, &fetcher).await;
    if has_fwd && !expanded.is_empty() {
        if expanded_forward_has_visual_media(&expanded) {
            quoted.has_forward_visual_media = true;
        }
        quoted.text = expanded;
    }
}

fn qqcli_bin_path() -> PathBuf {
    if let Some(ctx) = CTX.get() {
        return ctx.cfg.qqcli_bin();
    }
    let local_bin = user_home_dir().join(".local/bin/qqcli");
    if local_bin.is_file() {
        local_bin
    } else {
        default_scripts_dir().join("channels/qq/qq.py")
    }
}

fn memory_fts_bin_path() -> PathBuf {
    if let Some(ctx) = CTX.get() {
        return ctx.cfg.memory_fts_bin();
    }
    user_home_dir().join(".agents/skills/madoka-life/scripts/memory_fts.py")
}

const AUTO_RECALL_TIMEOUT_MS: u64 = 800;
const MAX_TURN_ATTACHMENTS: usize = 8;
const MAX_TURN_VIDEOS: usize = 2;
const MAX_TURN_DOCS: usize = 5;
const MAX_TURN_AUDIOS: usize = 2;
const MAX_VIDEO_AUDIO_SECS: u64 = 600;
const MAX_FORWARD_MEDIA_DEPTH: usize = 3;
const MAX_IMAGE_BYTES: u64 = 15 * 1024 * 1024;
const MAX_DOC_BYTES: u64 = 20 * 1024 * 1024;
static MEDIA_TURN_SEQ: AtomicU64 = AtomicU64::new(1);
static PROGRESS_TURN_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempProgressFile {
    path: PathBuf,
}

impl TempProgressFile {
    fn new() -> std::io::Result<Self> {
        let dir = PathBuf::from("/tmp/madoka-progress");
        std::fs::create_dir_all(&dir)?;
        let seq = PROGRESS_TURN_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = dir.join(format!("turn-{}-{seq}.jsonl", std::process::id()));
        std::fs::File::create(&path)?;
        Ok(Self { path })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempProgressFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn read_new_progress_messages(path: &Path, offset: &mut usize) -> Vec<String> {
    let Ok(bytes) = std::fs::read(path) else {
        return Vec::new();
    };
    if *offset >= bytes.len() {
        return Vec::new();
    }
    let slice = &bytes[*offset..];
    let Some(last_nl) = slice.iter().rposition(|&b| b == b'\n') else {
        return Vec::new();
    };
    let complete = &slice[..=last_nl];
    *offset += complete.len();

    let text = String::from_utf8_lossy(complete);
    let mut out = Vec::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let msg = serde_json::from_str::<Value>(trimmed)
            .ok()
            .and_then(|v| v.get("text").and_then(|t| t.as_str()).map(str::to_string))
            .unwrap_or_else(|| trimmed.to_string());
        let cleaned = msg.trim();
        if !cleaned.is_empty() {
            out.push(cleaned.to_string());
        }
    }
    out
}

struct TempMediaDir {
    root: PathBuf,
}

impl TempMediaDir {
    fn new() -> std::io::Result<Self> {
        let seq = MEDIA_TURN_SEQ.fetch_add(1, Ordering::Relaxed);
        let root = PathBuf::from(format!("/tmp/madoka-media/turn-{}-{seq}", std::process::id()));
        std::fs::create_dir_all(root.join("dl"))?;
        std::fs::create_dir_all(root.join("work"))?;
        std::fs::create_dir_all(root.join("out"))?;
        Ok(Self { root })
    }

    fn path(&self) -> &Path {
        &self.root
    }

    fn lock_readonly(&self) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for sub in ["quoted", "incoming"] {
                let p = self.root.join(sub);
                if p.exists() {
                    let _ = std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o555));
                }
            }
            let _ = std::fs::set_permissions(&self.root, std::fs::Permissions::from_mode(0o555));
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum DownloadedMediaKind {
    Image,
    AnimatedImage {
        sampled: usize,
        total: usize,
    },
    VideoFrames {
        sampled: usize,
        duration_secs: f64,
    },
    VideoAudio {
        format: String,
        duration_secs: Option<f64>,
    },
    SandboxedDoc {
        file_name: String,
        doc_kind: String,
        chars: usize,
        pages: Option<usize>,
    },
    SandboxedPdf {
        file_name: String,
        pages: Option<usize>,
        likely_scanned: bool,
    },
    SandboxedImage {
        file_name: String,
    },
    SandboxedAudio {
        file_name: String,
        format: String,
        duration_secs: Option<f64>,
    },
    VoiceRecord {
        format: String,
        duration_secs: Option<f64>,
        transcript: Option<String>,
    },
    VoiceTranscriptOnly {
        transcript: String,
    },
}

const MAX_VOICE_TRANSCRIPT_CHARS: usize = 2000;

fn sanitize_voice_transcript(raw: &str) -> Option<String> {
    let cleaned = raw.replace('\0', "").replace("\r\n", "\n").replace('\r', "\n");
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut clipped: String = trimmed.chars().take(MAX_VOICE_TRANSCRIPT_CHARS).collect();
    if trimmed.chars().count() > MAX_VOICE_TRANSCRIPT_CHARS {
        clipped.push_str("...");
    }
    Some(clipped)
}

fn format_audio_duration(secs: f64) -> String {
    if secs <= 0.0 || !secs.is_finite() {
        return String::new();
    }
    let total = secs.round() as u64;
    let mins = total / 60;
    let rem = total % 60;
    if mins > 0 {
        format!("{mins}分{rem:02}秒")
    } else {
        format!("{secs:.1}秒")
    }
}

#[derive(Debug, Clone, PartialEq)]
struct DownloadedMedia {
    path: Option<PathBuf>,
    kind: DownloadedMediaKind,
}

fn format_downloaded_media_entry(is_quoted: bool, item: &DownloadedMedia, local_tools: bool) -> String {
    let scope = if is_quoted { "引用" } else { "当前消息" };
    let (path_suffix, listen, view_scan, view_pdf) = match &item.path {
        Some(path) if local_tools => (
            format!(" {}", path.display()),
            "，请调用read_file直接收听",
            "，建议直接read_file查看",
            "，看图表/排版可直接read_file",
        ),
        _ => (String::new(), "", "", ""),
    };
    match (&item.kind, &item.path) {
        (DownloadedMediaKind::VoiceRecord { format, duration_secs, transcript }, Some(_)) => {
            let dur = duration_secs
                .map(format_audio_duration)
                .filter(|s| !s.is_empty())
                .map(|s| format!("，时长约{s}"))
                .unwrap_or_default();
            let mut line = format!(
                "- [{scope}语音({format}{dur}，已通过隔离沙箱校验{listen})]{path_suffix}\n"
            );
            if let Some(text) = transcript {
                line.push_str(&format!("  QQ官方语音转文字参考: {text}\n"));
            }
            line
        }
        (DownloadedMediaKind::VoiceTranscriptOnly { transcript }, _) => {
            format!(
                "- [{scope}语音转文字（原音频转码未成功，以下为QQ官方语音转文字参考）] {transcript}\n"
            )
        }
        (kind, Some(_)) => {
            let label = match kind {
                DownloadedMediaKind::AnimatedImage { sampled, total }
                    if *sampled > 0 && *total > 0 =>
                {
                    format!("{scope}动图抽帧(共{total}帧，已按时间序抽{sampled}帧拼图)")
                }
                DownloadedMediaKind::AnimatedImage { .. } => format!("{scope}动图抽帧拼图"),
                DownloadedMediaKind::VideoFrames {
                    sampled,
                    duration_secs,
                } if *sampled > 0 && *duration_secs > 0.0 => {
                    format!(
                        "{scope}视频切片(时长约{duration_secs:.1}秒，已按时间序抽{sampled}帧拼图)"
                    )
                }
                DownloadedMediaKind::VideoFrames { .. } => format!("{scope}视频切片拼图"),
                DownloadedMediaKind::VideoAudio {
                    format,
                    duration_secs,
                } => {
                    let dur = duration_secs
                        .map(format_audio_duration)
                        .filter(|s| !s.is_empty())
                        .map(|s| format!("，时长约{s}"))
                        .unwrap_or_default();
                    format!("{scope}视频音轨({format}{dur}，已通过隔离沙箱校验{listen})")
                }
                DownloadedMediaKind::SandboxedDoc {
                    file_name,
                    doc_kind,
                    chars,
                    pages,
                } => match pages {
                    Some(p) => format!("{scope}文档「{file_name}」沙箱提取文本({doc_kind}，共{p}页，约{chars}字)"),
                    None => format!("{scope}文档「{file_name}」沙箱提取文本({doc_kind}，约{chars}字)"),
                },
                DownloadedMediaKind::SandboxedPdf {
                    file_name,
                    pages,
                    likely_scanned,
                } => {
                    let pinfo = pages.map(|p| format!("共{p}页，")).unwrap_or_default();
                    if *likely_scanned {
                        format!("{scope}PDF「{file_name}」({pinfo}疑似扫描件{view_scan})")
                    } else {
                        format!("{scope}PDF「{file_name}」({pinfo}安全校验原PDF{view_pdf})")
                    }
                }
                DownloadedMediaKind::SandboxedImage { file_name } => {
                    format!("{scope}文档图片「{file_name}」")
                }
                DownloadedMediaKind::SandboxedAudio {
                    file_name,
                    format,
                    duration_secs,
                } => {
                    let dur = duration_secs
                        .map(format_audio_duration)
                        .filter(|s| !s.is_empty())
                        .map(|s| format!("，时长约{s}"))
                        .unwrap_or_default();
                    format!("{scope}音频「{file_name}」({format}{dur}，已通过隔离沙箱校验{listen})")
                }
                DownloadedMediaKind::Image => format!("{scope}图片"),
                DownloadedMediaKind::VoiceRecord { .. } | DownloadedMediaKind::VoiceTranscriptOnly { .. } => {
                    unreachable!()
                }
            };
            format!("- [{label}]{path_suffix}\n")
        }
        _ => String::new(),
    }
}

#[cfg(unix)]
fn make_dirs_writable_recursive(dir: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755));
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                make_dirs_writable_recursive(&p);
            }
        }
    }
}

fn force_remove_media_tree(root: &Path) {
    #[cfg(unix)]
    {
        if root.exists() {
            make_dirs_writable_recursive(root);
        }
    }
    let _ = std::fs::remove_dir_all(root);
}

fn is_pid_alive(pid: u32) -> bool {
    if pid == std::process::id() {
        return true;
    }
    std::process::Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(true)
}

fn cleanup_stale_media_dirs_in(base: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(base) else {
        return 0;
    };
    let mut removed = 0usize;
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(rest) = name.strip_prefix("turn-") else {
            continue;
        };
        let Some((pid_str, _seq)) = rest.split_once('-') else {
            continue;
        };
        let Ok(pid) = pid_str.parse::<u32>() else {
            continue;
        };
        if !is_pid_alive(pid) {
            force_remove_media_tree(&path);
            removed += 1;
        }
    }
    removed
}

impl Drop for TempMediaDir {
    fn drop(&mut self) {
        force_remove_media_tree(&self.root);
    }
}

async fn download_message_media(
    msg_id: i32,
    out_dir: &Path,
    max_count: usize,
    voice_mode: PeerVoiceMode,
    cancel_rx: &mut watch::Receiver<bool>,
) -> Vec<DownloadedMedia> {
    if max_count == 0 || is_cancelled(cancel_rx) {
        return Vec::new();
    }
    if std::fs::create_dir_all(out_dir).is_err() {
        return Vec::new();
    }

    let mut cmd = tokio::process::Command::new(qqcli_bin_path());
    cmd.arg("download")
        .arg("--out")
        .arg(out_dir)
        .arg("--depth")
        .arg(MAX_FORWARD_MEDIA_DEPTH.to_string())
        .arg("--visual-only")
        .arg("--sandbox-files")
        .arg("--include-records")
        .arg("--record-mode")
        .arg(voice_mode.as_cli_arg())
        .arg("--delete-raw-video")
        .arg("--max-videos")
        .arg(MAX_TURN_VIDEOS.to_string())
        .arg("--max-docs")
        .arg(MAX_TURN_DOCS.to_string())
        .arg("--max-doc-bytes")
        .arg(MAX_DOC_BYTES.to_string())
        .arg("--max-audios")
        .arg(MAX_TURN_AUDIOS.to_string())
        .arg("--extract-video-audio")
        .arg("--max-video-audio-secs")
        .arg(MAX_VIDEO_AUDIO_SECS.to_string())
        .arg("--max-video-audio-bytes")
        .arg(MAX_DOC_BYTES.to_string())
        .arg("--max-files")
        .arg(max_count.to_string())
        .arg("--json")
        .arg(msg_id.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let output = tokio::select! {
        biased;
        _ = wait_cancelled(cancel_rx) => return Vec::new(),
        res = tokio::time::timeout(Duration::from_secs(75), cmd.output()) => match res {
            Ok(Ok(out)) if out.status.success() => out,
            Ok(Ok(out)) => {
                let err = String::from_utf8_lossy(&out.stderr);
                eprintln!("[media] qqcli download #{msg_id} failed: {}", err.trim());
                return Vec::new();
            }
            Ok(Err(e)) => {
                eprintln!("[media] failed to launch qqcli download #{msg_id}: {e}");
                return Vec::new();
            }
            Err(_) => {
                eprintln!("[media] qqcli download #{msg_id} timed out");
                return Vec::new();
            }
        }
    };

    let Ok(items) = serde_json::from_slice::<Vec<Value>>(&output.stdout) else {
        return Vec::new();
    };
    let Ok(canon_dir) = std::fs::canonicalize(out_dir) else {
        return Vec::new();
    };

    let mut media = Vec::new();
    for item in items {
        if media.len() >= max_count {
            break;
        }
        let stype = item.get("type").and_then(|v| v.as_str()).unwrap_or("");
        let raw_path = item.get("path").and_then(|v| v.as_str());

        if stype == "file" && item.get("sandboxed").and_then(|v| v.as_bool()).unwrap_or(false) {
            let file_name = item
                .get("file_name")
                .and_then(|v| v.as_str())
                .unwrap_or("文档")
                .to_string();
            let doc_kind = item
                .get("kind")
                .and_then(|v| v.as_str())
                .unwrap_or("doc")
                .to_string();
            let chars = item.get("chars").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
            let pages = item.get("pages").and_then(|v| v.as_u64()).map(|n| n as usize);
            let likely_scanned = item
                .get("likely_scanned")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);

            if let Some(tp) = item.get("text_path").and_then(|v| v.as_str()) {
                if let Ok(canon_file) = std::fs::canonicalize(tp) {
                    if canon_file.starts_with(&canon_dir) {
                        if let Ok(meta) = std::fs::metadata(&canon_file) {
                            if meta.is_file() && meta.len() > 0 && meta.len() <= MAX_DOC_BYTES {
                                #[cfg(unix)]
                                {
                                    use std::os::unix::fs::PermissionsExt;
                                    let _ = std::fs::set_permissions(
                                        &canon_file,
                                        std::fs::Permissions::from_mode(0o444),
                                    );
                                }
                                media.push(DownloadedMedia {
                                    path: Some(canon_file),
                                    kind: DownloadedMediaKind::SandboxedDoc {
                                        file_name: file_name.clone(),
                                        doc_kind,
                                        chars,
                                        pages,
                                    },
                                });
                            }
                        }
                    }
                }
            }
            if media.len() < max_count {
                if let Some(pp) = item.get("pdf_path").and_then(|v| v.as_str()) {
                    if let Ok(canon_file) = std::fs::canonicalize(pp) {
                        if canon_file.starts_with(&canon_dir) {
                            if let Ok(meta) = std::fs::metadata(&canon_file) {
                                if meta.is_file() && meta.len() > 0 && meta.len() <= MAX_DOC_BYTES {
                                    #[cfg(unix)]
                                    {
                                        use std::os::unix::fs::PermissionsExt;
                                        let _ = std::fs::set_permissions(
                                            &canon_file,
                                            std::fs::Permissions::from_mode(0o444),
                                        );
                                    }
                                    media.push(DownloadedMedia {
                                        path: Some(canon_file),
                                        kind: DownloadedMediaKind::SandboxedPdf {
                                            file_name,
                                            pages,
                                            likely_scanned,
                                        },
                                    });
                                }
                            }
                        }
                    }
                }
            }
            continue;
        }
        if stype == "file_image"
            && item.get("sandboxed").and_then(|v| v.as_bool()).unwrap_or(false)
        {
            if let Some(rp) = raw_path {
                if let Ok(canon_file) = std::fs::canonicalize(rp) {
                    if canon_file.starts_with(&canon_dir) {
                        if let Ok(meta) = std::fs::metadata(&canon_file) {
                            if meta.is_file() && meta.len() > 0 && meta.len() <= MAX_DOC_BYTES {
                                #[cfg(unix)]
                                {
                                    use std::os::unix::fs::PermissionsExt;
                                    let _ = std::fs::set_permissions(
                                        &canon_file,
                                        std::fs::Permissions::from_mode(0o444),
                                    );
                                }
                                let file_name = item
                                    .get("file_name")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("图片文件")
                                    .to_string();
                                media.push(DownloadedMedia {
                                    path: Some(canon_file),
                                    kind: DownloadedMediaKind::SandboxedImage { file_name },
                                });
                            }
                        }
                    }
                }
            }
            continue;
        }
        if stype == "file_audio"
            && item.get("sandboxed").and_then(|v| v.as_bool()).unwrap_or(false)
        {
            if let Some(rp) = raw_path {
                if let Ok(canon_file) = std::fs::canonicalize(rp) {
                    if canon_file.starts_with(&canon_dir) {
                        if let Ok(meta) = std::fs::metadata(&canon_file) {
                            if meta.is_file() && meta.len() > 0 && meta.len() <= MAX_DOC_BYTES {
                                #[cfg(unix)]
                                {
                                    use std::os::unix::fs::PermissionsExt;
                                    let _ = std::fs::set_permissions(
                                        &canon_file,
                                        std::fs::Permissions::from_mode(0o444),
                                    );
                                }
                                let file_name = item
                                    .get("file_name")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("音频文件")
                                    .to_string();
                                let format = item
                                    .get("format")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("audio")
                                    .to_string();
                                let duration_secs = item
                                    .get("duration_secs")
                                    .and_then(|v| v.as_f64())
                                    .filter(|d| d.is_finite() && *d > 0.0);
                                media.push(DownloadedMedia {
                                    path: Some(canon_file),
                                    kind: DownloadedMediaKind::SandboxedAudio {
                                        file_name,
                                        format,
                                        duration_secs,
                                    },
                                });
                            }
                        }
                    }
                }
            }
            continue;
        }
        if stype == "record_audio"
            && item.get("sandboxed").and_then(|v| v.as_bool()).unwrap_or(false)
        {
            let transcript = item
                .get("transcript")
                .and_then(|v| v.as_str())
                .and_then(sanitize_voice_transcript);
            let mut pushed_audio = false;
            if let Some(rp) = raw_path {
                if let Ok(canon_file) = std::fs::canonicalize(rp) {
                    if canon_file.starts_with(&canon_dir) {
                        if let Ok(meta) = std::fs::metadata(&canon_file) {
                            if meta.is_file() && meta.len() > 0 && meta.len() <= MAX_DOC_BYTES {
                                #[cfg(unix)]
                                {
                                    use std::os::unix::fs::PermissionsExt;
                                    let _ = std::fs::set_permissions(
                                        &canon_file,
                                        std::fs::Permissions::from_mode(0o444),
                                    );
                                }
                                let format = item
                                    .get("format")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("mp3")
                                    .to_string();
                                let duration_secs = item
                                    .get("duration_secs")
                                    .and_then(|v| v.as_f64())
                                    .filter(|d| d.is_finite() && *d > 0.0);
                                media.push(DownloadedMedia {
                                    path: Some(canon_file),
                                    kind: DownloadedMediaKind::VoiceRecord {
                                        format,
                                        duration_secs,
                                        transcript: transcript.clone(),
                                    },
                                });
                                pushed_audio = true;
                            }
                        }
                    }
                }
            }
            if !pushed_audio {
                if let Some(text) = transcript {
                    media.push(DownloadedMedia {
                        path: None,
                        kind: DownloadedMediaKind::VoiceTranscriptOnly { transcript: text },
                    });
                }
            }
            continue;
        }
        if stype == "record_text" {
            if let Some(transcript) = item
                .get("transcript")
                .and_then(|v| v.as_str())
                .and_then(sanitize_voice_transcript)
            {
                media.push(DownloadedMedia {
                    path: None,
                    kind: DownloadedMediaKind::VoiceTranscriptOnly { transcript },
                });
            }
            continue;
        }

        let (chosen_path, kind) = if stype == "image" {
            let frames_path = item
                .get("animated")
                .and_then(|v| v.as_bool())
                .filter(|&b| b)
                .and_then(|_| item.get("frames_path").and_then(|v| v.as_str()));

            if let Some(fp) = frames_path {
                let sampled = item
                    .get("sampled_frames")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0) as usize;
                let total = item
                    .get("frame_count")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0) as usize;
                // Remove raw un-split animated file inside the per-turn temp dir once grid is ready
                if let Some(rp) = raw_path {
                    if rp != fp {
                        if let Ok(canon_raw) = std::fs::canonicalize(rp) {
                            if canon_raw.starts_with(&canon_dir) {
                                let _ = std::fs::remove_file(&canon_raw);
                            }
                        }
                    }
                }
                (fp, DownloadedMediaKind::AnimatedImage { sampled, total })
            } else if let Some(rp) = raw_path {
                (rp, DownloadedMediaKind::Image)
            } else {
                continue;
            }
        } else if stype == "video" {
            let frames_path = item
                .get("video_sliced")
                .and_then(|v| v.as_bool())
                .filter(|&b| b)
                .and_then(|_| item.get("frames_path").and_then(|v| v.as_str()));
            let audio_path = item.get("audio_path").and_then(|v| v.as_str());
            let audio_sandboxed = item
                .get("audio_sandboxed")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            // Defensively remove raw video if it somehow remained inside out_dir
            if let Some(rp) = raw_path {
                if frames_path != Some(rp) && audio_path != Some(rp) {
                    if let Ok(canon_raw) = std::fs::canonicalize(rp) {
                        if canon_raw.starts_with(&canon_dir) {
                            let _ = std::fs::remove_file(&canon_raw);
                        }
                    }
                }
            }
            if let Some(fp) = frames_path {
                if fp.to_ascii_lowercase().ends_with(".png") {
                    if let Ok(canon_file) = std::fs::canonicalize(fp) {
                        if canon_file.starts_with(&canon_dir) {
                            if let Ok(meta) = std::fs::metadata(&canon_file) {
                                if meta.is_file() && meta.len() > 0 && meta.len() <= MAX_IMAGE_BYTES
                                {
                                    #[cfg(unix)]
                                    {
                                        use std::os::unix::fs::PermissionsExt;
                                        let _ = std::fs::set_permissions(
                                            &canon_file,
                                            std::fs::Permissions::from_mode(0o444),
                                        );
                                    }
                                    let sampled = item
                                        .get("sampled_frames")
                                        .and_then(|v| v.as_u64())
                                        .unwrap_or(0)
                                        as usize;
                                    let duration_secs = item
                                        .get("duration_secs")
                                        .and_then(|v| v.as_f64())
                                        .unwrap_or(0.0);
                                    media.push(DownloadedMedia {
                                        path: Some(PathBuf::from(fp)),
                                        kind: DownloadedMediaKind::VideoFrames {
                                            sampled,
                                            duration_secs,
                                        },
                                    });
                                }
                            }
                        }
                    }
                }
            }
            if let Some(ap) = audio_path {
                if let Ok(canon_audio) = std::fs::canonicalize(ap) {
                    if canon_audio.starts_with(&canon_dir) {
                        let valid_audio = audio_sandboxed
                            && media.len() < max_count
                            && ap.to_ascii_lowercase().ends_with(".m4a")
                            && std::fs::metadata(&canon_audio)
                                .map(|m| m.is_file() && m.len() > 0 && m.len() <= MAX_DOC_BYTES)
                                .unwrap_or(false);
                        if valid_audio {
                            #[cfg(unix)]
                            {
                                use std::os::unix::fs::PermissionsExt;
                                let _ = std::fs::set_permissions(
                                    &canon_audio,
                                    std::fs::Permissions::from_mode(0o444),
                                );
                            }
                            let format = item
                                .get("audio_format")
                                .and_then(|v| v.as_str())
                                .unwrap_or("m4a")
                                .to_string();
                            let duration_secs = item
                                .get("audio_duration_secs")
                                .and_then(|v| v.as_f64())
                                .filter(|d| d.is_finite() && *d > 0.0);
                            media.push(DownloadedMedia {
                                path: Some(canon_audio),
                                kind: DownloadedMediaKind::VideoAudio {
                                    format,
                                    duration_secs,
                                },
                            });
                        } else {
                            let _ = std::fs::remove_file(&canon_audio);
                        }
                    }
                }
            }
            continue;
        } else {
            continue;
        };

        let Ok(canon_file) = std::fs::canonicalize(chosen_path) else {
            continue;
        };
        if !canon_file.starts_with(&canon_dir) {
            continue;
        }
        let Ok(meta) = std::fs::metadata(&canon_file) else {
            continue;
        };
        if !meta.is_file() || meta.len() == 0 || meta.len() > MAX_IMAGE_BYTES {
            continue;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&canon_file, std::fs::Permissions::from_mode(0o444));
        }
        media.push(DownloadedMedia {
            path: Some(PathBuf::from(chosen_path)),
            kind,
        });
    }
    media
}

const MAX_QUOTE_CHAIN_DEPTH: usize = 3;

fn resolve_effective_incoming_text(
    incoming_text: &str,
    is_at_bot: bool,
    has_forwards: bool,
    has_images: bool,
    has_videos: bool,
    has_files: bool,
    has_records: bool,
    has_quote: bool,
) -> String {
    if !incoming_text.trim().is_empty() {
        return incoming_text.to_string();
    }
    if has_forwards {
        return "[合并转发]".to_string();
    }
    if has_images {
        return "[图片]".to_string();
    }
    if has_videos {
        return "[视频]".to_string();
    }
    if has_files {
        return "[文件]".to_string();
    }
    if has_records {
        return "[语音]".to_string();
    }
    if is_at_bot {
        if has_quote {
            return "[引用了上述消息并仅 @ 了你，未附带额外文字]".to_string();
        }
        return "[仅 @ 了你，未附带文字]".to_string();
    }
    incoming_text.to_string()
}

async fn fetch_quoted_message(bot: &RuntimeBot, reply_msg_id: i32) -> Option<QuotedMessage> {
    let resp = tokio::time::timeout(Duration::from_secs(4), bot.get_msg(reply_msg_id))
        .await
        .ok()?
        .ok()?;
    if resp.retcode != 0 {
        return None;
    }
    let mut quoted = parse_quoted_from_data(&resp.data)?;
    if quoted.msg_id.is_none() {
        quoted.msg_id = Some(reply_msg_id);
    }
    Some(quoted)
}

const MAX_STICKER_FILE_BYTES: usize = 5 * 1024 * 1024;

#[derive(Debug, Deserialize)]
struct StickerManifest {
    #[serde(default)]
    stickers: Vec<StickerManifestEntry>,
}

#[derive(Debug, Deserialize)]
struct StickerManifestEntry {
    id: String,
    file: String,
}

#[derive(Debug, PartialEq, Eq)]
enum MsgPart<'a> {
    Text(&'a str),
    At(&'a str),
    Sticker(&'a str),
    Image(&'a str),
    Poke(Option<&'a str>),
}

fn is_valid_at_target(s: &str) -> bool {
    s == "all" || (!s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
}

fn is_valid_poke_qq(s: &str) -> bool {
    (5..=15).contains(&s.len())
        && s.bytes().all(|b| b.is_ascii_digit())
        && s.parse::<i64>().is_ok_and(|id| id > 0)
}

fn is_valid_sticker_token(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 48
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn stickers_dir_path() -> PathBuf {
    if let Some(ctx) = CTX.get() {
        return ctx.cfg.stickers_dir.clone();
    }
    std::env::var("MADOKA_STICKERS_DIR")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| default_madoka_home().join("stickers"))
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = chunk.get(1).copied().unwrap_or(0) as u32;
        let b2 = chunk.get(2).copied().unwrap_or(0) as u32;
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn resolve_sticker_base64_in_dir(stickers_dir: &Path, sticker_id: &str) -> Option<String> {
    let normalized = sticker_id.trim().to_ascii_lowercase();
    if !is_valid_sticker_token(&normalized) {
        return None;
    }
    let manifest_path = stickers_dir.join("manifest.json");
    let raw = std::fs::read_to_string(&manifest_path).ok()?;
    let manifest: StickerManifest = serde_json::from_str(&raw).ok()?;
    let entry = manifest
        .stickers
        .into_iter()
        .find(|e| e.id.eq_ignore_ascii_case(&normalized))?;
    let file_name = entry.file.trim();
    if file_name.is_empty()
        || file_name.contains('/')
        || file_name.contains('\\')
        || file_name.contains("..")
    {
        eprintln!("[madoka] rejected unsafe sticker filename for id={normalized}: {file_name:?}");
        return None;
    }
    let canon_dir = std::fs::canonicalize(stickers_dir).ok()?;
    let canon_file = std::fs::canonicalize(stickers_dir.join(file_name)).ok()?;
    if !canon_file.starts_with(&canon_dir) {
        eprintln!("[madoka] rejected sticker path escaping stickers dir: {}", canon_file.display());
        return None;
    }
    let meta = std::fs::metadata(&canon_file).ok()?;
    if !meta.is_file() || meta.len() == 0 || meta.len() as usize > MAX_STICKER_FILE_BYTES {
        eprintln!("[madoka] rejected sticker size={} for id={normalized}", meta.len());
        return None;
    }
    let bytes = std::fs::read(&canon_file).ok()?;
    Some(format!("base64://{}", base64_encode(&bytes)))
}

const MAX_LOCAL_IMAGE_FILE_BYTES: usize = 20 * 1024 * 1024;
const MAX_GUEST_IMAGE_FILE_BYTES: usize = 10 * 1024 * 1024;
const MAX_GUEST_REPLY_IMAGES: usize = 2;

#[derive(Debug, Clone)]
struct LocalImagePolicy {
    enabled: bool,
    allowed_roots: Vec<PathBuf>,
    fresh_only_roots: Vec<PathBuf>,
    min_mtime: Option<std::time::SystemTime>,
    max_images_per_reply: Option<usize>,
    max_file_bytes: usize,
}

impl LocalImagePolicy {
    fn disabled() -> Self {
        Self {
            enabled: false,
            allowed_roots: Vec::new(),
            fresh_only_roots: Vec::new(),
            min_mtime: None,
            max_images_per_reply: Some(0),
            max_file_bytes: MAX_GUEST_IMAGE_FILE_BYTES,
        }
    }

    fn owner_default() -> Self {
        Self {
            enabled: true,
            allowed_roots: allowed_local_image_roots(),
            fresh_only_roots: Vec::new(),
            min_mtime: None,
            max_images_per_reply: None,
            max_file_bytes: MAX_LOCAL_IMAGE_FILE_BYTES,
        }
    }

    fn guest_turn(
        out_dir: PathBuf,
        guest_brain_dir: Option<PathBuf>,
        turn_started_at: std::time::SystemTime,
    ) -> Self {
        let min_mtime = turn_started_at
            .checked_sub(Duration::from_secs(5))
            .unwrap_or(turn_started_at);
        Self {
            enabled: true,
            allowed_roots: vec![out_dir],
            fresh_only_roots: guest_brain_dir.into_iter().collect(),
            min_mtime: Some(min_mtime),
            max_images_per_reply: Some(MAX_GUEST_REPLY_IMAGES),
            max_file_bytes: MAX_GUEST_IMAGE_FILE_BYTES,
        }
    }
}

fn has_valid_image_magic(bytes: &[u8]) -> bool {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return true;
    }
    if bytes.len() >= 3 && bytes[0] == 0xff && bytes[1] == 0xd8 && bytes[2] == 0xff {
        return true;
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return true;
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return true;
    }
    false
}

fn allowed_local_image_roots() -> Vec<PathBuf> {
    if let Some(ctx) = CTX.get() {
        return ctx.cfg.allowed_local_image_roots();
    }
    vec![
        default_madoka_home().join("life"),
        user_home_dir().join(".gemini/antigravity-cli/brain"),
        PathBuf::from("/tmp/madoka-media"),
    ]
}

fn is_allowed_image_ext(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| {
            matches!(
                ext.to_ascii_lowercase().as_str(),
                "png" | "jpg" | "jpeg" | "webp" | "gif"
            )
        })
}

fn path_has_hidden_component(rel: &Path) -> bool {
    rel.components().any(|c| {
        c.as_os_str()
            .to_str()
            .is_some_and(|s| s.starts_with('.'))
    })
}

fn resolve_local_image_base64_with_policy(
    path_str: &str,
    policy: &LocalImagePolicy,
) -> Option<String> {
    if !policy.enabled {
        return None;
    }
    let trimmed = path_str.trim();
    if !trimmed.starts_with('/') || trimmed.contains('\n') || trimmed.contains('\r') {
        return None;
    }
    let canon_file = std::fs::canonicalize(trimmed).ok()?;
    if !is_allowed_image_ext(&canon_file) {
        eprintln!("[madoka] rejected non-image local path: {}", canon_file.display());
        return None;
    }
    let meta = std::fs::metadata(&canon_file).ok()?;
    if !meta.is_file() || meta.len() == 0 || meta.len() as usize > policy.max_file_bytes {
        eprintln!("[madoka] rejected local image size={} for {}", meta.len(), canon_file.display());
        return None;
    }

    let in_allowed_root = policy.allowed_roots.iter().any(|root| {
        std::fs::canonicalize(root)
            .map(|canon_root| canon_file.starts_with(&canon_root))
            .unwrap_or(false)
    });

    let in_fresh_root = if in_allowed_root {
        false
    } else {
        policy.fresh_only_roots.iter().any(|root| {
            let Ok(canon_root) = std::fs::canonicalize(root) else {
                return false;
            };
            let Ok(rel) = canon_file.strip_prefix(&canon_root) else {
                return false;
            };
            if path_has_hidden_component(rel) {
                return false;
            }
            match (policy.min_mtime, meta.modified().ok()) {
                (Some(min_t), Some(mtime)) => mtime >= min_t,
                _ => false,
            }
        })
    };

    if !in_allowed_root && !in_fresh_root {
        eprintln!("[madoka] rejected local image outside allowed policy: {}", canon_file.display());
        return None;
    }
    let bytes = std::fs::read(&canon_file).ok()?;
    if !has_valid_image_magic(&bytes) {
        eprintln!("[madoka] rejected local image with invalid magic header: {}", canon_file.display());
        return None;
    }
    Some(format!("base64://{}", base64_encode(&bytes)))
}

fn parse_at_parts(text: &str) -> Vec<MsgPart<'_>> {
    let mut parts = Vec::new();
    let mut pos = 0usize;
    let mut text_start = 0usize;

    while pos < text.len() {
        let rest = &text[pos..];
        let matched = if let Some(after) = rest.strip_prefix("[at:") {
            after.find(']').and_then(|rel_end| {
                let target = &after[..rel_end];
                if is_valid_at_target(target) {
                    Some((MsgPart::At(target), 4 + rel_end + 1))
                } else {
                    None
                }
            })
        } else if let Some(after) = rest.strip_prefix("[CQ:at,qq=") {
            after.find(']').and_then(|rel_end| {
                let target = &after[..rel_end];
                if is_valid_at_target(target) {
                    Some((MsgPart::At(target), 10 + rel_end + 1))
                } else {
                    None
                }
            })
        } else if let Some(after) = rest.strip_prefix("[sticker:") {
            after.find(']').and_then(|rel_end| {
                let sid = &after[..rel_end];
                if is_valid_sticker_token(sid) {
                    Some((MsgPart::Sticker(sid), 9 + rel_end + 1))
                } else {
                    None
                }
            })
        } else if let Some(after) = rest.strip_prefix("[image:") {
            after.find(']').and_then(|rel_end| {
                let path_str = after[..rel_end].trim();
                if path_str.starts_with('/') && !path_str.contains('\n') && !path_str.contains('\r')
                {
                    Some((MsgPart::Image(path_str), 7 + rel_end + 1))
                } else {
                    None
                }
            })
        } else if rest.starts_with("[poke]") {
            Some((MsgPart::Poke(None), 6))
        } else if let Some(after) = rest.strip_prefix("[poke:") {
            after.find(']').and_then(|rel_end| {
                let target = after[..rel_end].trim();
                if is_valid_poke_qq(target) {
                    Some((MsgPart::Poke(Some(target)), 6 + rel_end + 1))
                } else {
                    None
                }
            })
        } else {
            None
        };

        if let Some((part, total_len)) = matched {
            if pos > text_start {
                parts.push(MsgPart::Text(&text[text_start..pos]));
            }
            parts.push(part);
            pos += total_len;
            text_start = pos;
        } else if let Some(ch) = rest.chars().next() {
            pos += ch.len_utf8();
        } else {
            break;
        }
    }

    if text_start < text.len() {
        parts.push(MsgPart::Text(&text[text_start..]));
    }
    parts
}

fn needs_space_after_at(next_text: &str) -> bool {
    let Some(ch) = next_text.chars().next() else {
        return false;
    };
    !ch.is_whitespace() && !matches!(ch, '，' | '。' | '！' | '？' | ',' | '.' | '!' | '?' | '：' | ':')
}

fn push_sticker_segment(msg: &mut Message, stickers_dir: &Path, sticker_id: &str) {
    if let Some(b64_uri) = resolve_sticker_base64_in_dir(stickers_dir, sticker_id) {
        msg.push(Segment {
            kind: "image".to_string(),
            data: serde_json::json!({
                "file": b64_uri,
                "sub_type": 1,
                "summary": "[动画表情]",
            }),
        });
    } else {
        eprintln!("[madoka] sticker not found or unreadable, skipping: {sticker_id}");
    }
}

fn push_local_image_segment_with_policy(
    msg: &mut Message,
    path_str: &str,
    policy: &LocalImagePolicy,
    remaining_images: &mut Option<usize>,
) {
    if !policy.enabled {
        eprintln!("[madoka] local image tag ignored (disabled): {path_str}");
        return;
    }
    if let Some(rem) = remaining_images.as_mut() {
        if *rem == 0 {
            eprintln!("[madoka] local image quota exceeded, skipping: {path_str}");
            return;
        }
    }
    if let Some(b64_uri) = resolve_local_image_base64_with_policy(path_str, policy) {
        if let Some(rem) = remaining_images.as_mut() {
            *rem = rem.saturating_sub(1);
        }
        msg.push(Segment {
            kind: "image".to_string(),
            data: serde_json::json!({
                "file": b64_uri,
            }),
        });
    } else {
        eprintln!("[madoka] local image not found or disallowed, skipping: {path_str}");
    }
}

fn auto_recall_scope(full_access: bool, is_group: bool, prompt: &str) -> Option<&'static str> {
    if !full_access {
        return None;
    }
    let trimmed = prompt.trim();
    if trimmed.is_empty() || trimmed.starts_with('/') {
        return None;
    }
    if trimmed.chars().filter(|c| !c.is_whitespace()).count() < 4 {
        return None;
    }
    if is_group {
        Some("safe-group")
    } else {
        Some("owner")
    }
}

async fn fetch_auto_recall_snippet(prompt: &str, scope: &str) -> Option<String> {
    let fts_bin = memory_fts_bin_path();
    if !fts_bin.is_file() {
        return None;
    }
    let query: String = prompt.trim().chars().take(300).collect();
    if query.is_empty() {
        return None;
    }
    let fut = tokio::process::Command::new("/usr/bin/python3")
        .arg(&fts_bin)
        .arg("auto")
        .arg(&query)
        .arg("--scope")
        .arg(scope)
        .stdin(Stdio::null())
        .output();
    match tokio::time::timeout(Duration::from_millis(AUTO_RECALL_TIMEOUT_MS), fut).await {
        Ok(Ok(out)) if out.status.success() => {
            let text = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if text.is_empty() {
                None
            } else {
                eprintln!(
                    "[auto-recall] injected {} chars (scope={scope})",
                    text.chars().count()
                );
                Some(text)
            }
        }
        Ok(Ok(out)) => {
            eprintln!(
                "[auto-recall] skipped (exit={:?}): {}",
                out.status.code(),
                String::from_utf8_lossy(&out.stderr).trim()
            );
            None
        }
        Ok(Err(e)) => {
            eprintln!("[auto-recall] spawn error: {e}");
            None
        }
        Err(_) => {
            eprintln!("[auto-recall] timed out after {AUTO_RECALL_TIMEOUT_MS}ms; skipping");
            None
        }
    }
}

/// Strip paired Markdown `**bold**` markers on a single line while preserving
/// URLs, power operators (`2**8`, `(a+b)**2`), single `*`, runs of 3+ `*`, and unpaired `**`.
fn strip_paired_bold_in_line(line: &str) -> String {
    if !line.contains("**") {
        return line.to_string();
    }

    let bytes = line.as_bytes();
    let mut candidates: Vec<(usize, bool, bool)> = Vec::new();
    let mut i = 0usize;
    while i + 1 < bytes.len() {
        if bytes[i] == b'*' && bytes[i + 1] == b'*' {
            let run_start = i;
            while i < bytes.len() && bytes[i] == b'*' {
                i += 1;
            }
            let run_len = i - run_start;
            if run_len != 2 {
                continue;
            }
            if is_inside_url(line, run_start) {
                continue;
            }
            let before = line[..run_start].chars().next_back();
            let after = line[run_start + 2..].chars().next();
            let is_power_op = (before.is_some_and(|c| c.is_ascii_alphanumeric())
                && after.is_some_and(|c| c.is_ascii_alphanumeric()))
                || (before == Some(')') && after.is_some_and(|c| c.is_ascii_digit()));
            if is_power_op {
                continue;
            }
            let can_open = after.is_some_and(|c| !c.is_whitespace());
            let can_close = before.is_some_and(|c| !c.is_whitespace());
            candidates.push((run_start, can_open, can_close));
        } else {
            i += 1;
        }
    }

    let mut strip_offsets: Vec<usize> = Vec::new();
    let mut open_pos: Option<usize> = None;
    for (pos, can_open, can_close) in candidates {
        if let Some(op) = open_pos {
            if can_close && pos > op + 2 {
                strip_offsets.push(op);
                strip_offsets.push(pos);
                open_pos = None;
                continue;
            }
        }
        if open_pos.is_none() && can_open {
            open_pos = Some(pos);
        }
    }

    if strip_offsets.is_empty() {
        return line.to_string();
    }
    strip_offsets.sort_unstable();

    let mut out = String::with_capacity(line.len());
    let mut cursor = 0usize;
    for pos in strip_offsets {
        out.push_str(&line[cursor..pos]);
        cursor = pos + 2;
    }
    out.push_str(&line[cursor..]);
    out
}

/// Lightweight pre-send Markdown cleanup for QQ plain text:
/// only strips fenced code markers (```` ``` ````) and paired bold markers (`**...**`),
/// leaving single `*` (kaomoji / multiplication), math powers, URLs, and normal prose untouched.
fn strip_light_markdown(text: &str) -> String {
    if !text.contains("**") && !text.contains("```") {
        return text.to_string();
    }

    let mut kept_lines: Vec<String> = Vec::new();
    for raw_line in text.split('\n') {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let trimmed = line.trim();
        if let Some(after_fence) = trimmed.strip_prefix("```") {
            if !after_fence.contains("```") {
                // Standalone opening/closing code fence line (e.g. ``` or ```rust): drop fence line.
                continue;
            }
        }
        let without_fences = if line.contains("```") {
            line.replace("```", "")
        } else {
            line.to_string()
        };
        kept_lines.push(strip_paired_bold_in_line(&without_fences));
    }

    kept_lines.join("\n")
}

fn build_qq_message_with_policy(
    text: &str,
    is_group: bool,
    stickers_dir: &Path,
    policy: &LocalImagePolicy,
    remaining_images: &mut Option<usize>,
) -> Message {
    let parts = parse_at_parts(text);
    let has_media = parts
        .iter()
        .any(|p| matches!(p, MsgPart::Sticker(_) | MsgPart::Image(_)));
    let has_poke = parts.iter().any(|p| matches!(p, MsgPart::Poke(_)));

    if !is_group && !has_media {
        let mut plain = String::new();
        for part in parts {
            if let MsgPart::Text(t) = part {
                plain.push_str(t);
            }
        }
        let cleaned = strip_light_markdown(&plain);
        let trimmed = cleaned.trim();
        if trimmed.is_empty() {
            return Message::new();
        }
        return Message::from(trimmed);
    }

    let visible_parts: Vec<&MsgPart<'_>> = parts
        .iter()
        .filter(|p| {
            if matches!(p, MsgPart::Poke(_)) {
                return false;
            }
            if (has_media || has_poke)
                && matches!(p, MsgPart::Text(t) if t.trim().is_empty())
            {
                return false;
            }
            true
        })
        .collect();

    let mut msg = Message::new();
    let last_idx = visible_parts.len().saturating_sub(1);
    for (idx, part) in visible_parts.iter().enumerate() {
        match part {
            MsgPart::Text(t) => {
                let cleaned = strip_light_markdown(t);
                let mut piece = cleaned.as_str();
                if (!is_group || has_poke) && idx == 0 {
                    piece = piece.trim_start();
                }
                if has_poke && idx == last_idx {
                    piece = piece.trim_end();
                }
                if !piece.is_empty() {
                    msg.push_text(piece);
                }
            }
            MsgPart::At(qq) => {
                if is_group {
                    msg.push_at(qq);
                    if let Some(MsgPart::Text(next_t)) = visible_parts.get(idx + 1) {
                        if needs_space_after_at(next_t) {
                            msg.push_text(" ");
                        }
                    }
                }
            }
            MsgPart::Sticker(sid) => {
                push_sticker_segment(&mut msg, stickers_dir, sid);
            }
            MsgPart::Image(path_str) => {
                push_local_image_segment_with_policy(&mut msg, path_str, policy, remaining_images);
            }
            MsgPart::Poke(_) => {}
        }
    }
    msg
}

#[cfg(test)]
fn build_qq_message_with_options(
    text: &str,
    is_group: bool,
    stickers_dir: &Path,
    allow_local_image: bool,
    allowed_image_roots: &[&Path],
) -> Message {
    let policy = LocalImagePolicy {
        enabled: allow_local_image,
        allowed_roots: allowed_image_roots.iter().map(|p| p.to_path_buf()).collect(),
        fresh_only_roots: Vec::new(),
        min_mtime: None,
        max_images_per_reply: None,
        max_file_bytes: MAX_LOCAL_IMAGE_FILE_BYTES,
    };
    let mut rem = None;
    build_qq_message_with_policy(text, is_group, stickers_dir, &policy, &mut rem)
}

#[cfg(test)]
fn build_qq_message_with_stickers_dir(text: &str, is_group: bool, stickers_dir: &Path) -> Message {
    build_qq_message_with_options(text, is_group, stickers_dir, false, &[])
}

fn build_qq_message_ex(text: &str, is_group: bool, allow_local_image: bool) -> Message {
    let dir = stickers_dir_path();
    let policy = if allow_local_image {
        LocalImagePolicy::owner_default()
    } else {
        LocalImagePolicy::disabled()
    };
    let mut rem = policy.max_images_per_reply;
    build_qq_message_with_policy(text, is_group, &dir, &policy, &mut rem)
}

fn build_qq_message(text: &str, is_group: bool) -> Message {
    build_qq_message_ex(text, is_group, false)
}

const MAX_REPLY_BUBBLES: usize = 6;
const MAX_SHORT_REPLY_BUBBLES: usize = 16;

fn is_inside_url(s: &str, byte_idx: usize) -> bool {
    let prefix = &s[..byte_idx];
    let token_start = prefix
        .rfind(|c: char| c.is_whitespace() || matches!(c, '（' | '(' | '「' | '《' | '【'))
        .map_or(0, |p| {
            let ch = prefix[p..].chars().next().unwrap();
            p + ch.len_utf8()
        });
    let token = &prefix[token_start..];
    token.starts_with("http://") || token.starts_with("https://")
}

fn split_reply_bubbles_with_mode(text: &str, short_mode: bool) -> Vec<String> {
    let max_bubbles = if short_mode {
        MAX_SHORT_REPLY_BUBBLES
    } else {
        MAX_REPLY_BUBBLES
    };
    crate::core::reply::split_bubbles_capped(text, max_bubbles)
}

#[cfg(test)]
fn split_reply_bubbles(text: &str) -> Vec<String> {
    split_reply_bubbles_with_mode(text, false)
}

fn bubble_pause_ms_with_mode(next_bubble: &str, short_mode: bool) -> u64 {
    let chars = next_bubble.chars().count() as u64;
    if short_mode {
        320 + (chars.saturating_mul(14)).min(680)
    } else {
        450 + (chars.saturating_mul(18)).min(1150)
    }
}

fn is_message_empty(msg: &Message) -> bool {
    msg.iter().next().is_none()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QuoteOverride {
    Auto,
    None,
    Msg(i32),
}

const PURE_QUOTE_PLACEHOLDER: &str = "[引用了上述消息并仅 @ 了你，未附带额外文字]";

fn extract_quote_override(text: &str) -> (QuoteOverride, String) {
    let mut mode = QuoteOverride::Auto;
    let mut out = String::with_capacity(text.len());
    let mut i = 0usize;
    while i < text.len() {
        let rest = &text[i..];
        if let Some(after) = rest.strip_prefix("[noquote]") {
            mode = QuoteOverride::None;
            i = text.len() - after.len();
            continue;
        }
        if let Some(after_prefix) = rest.strip_prefix("[reply:") {
            if let Some(close) = after_prefix.find(']') {
                let id_str = after_prefix[..close].trim();
                if let Ok(mid) = id_str.parse::<i32>() {
                    mode = QuoteOverride::Msg(mid);
                    i += "[reply:".len() + close + 1;
                    continue;
                }
            }
        }
        let ch = rest.chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    (mode, out.trim().to_string())
}

fn is_pure_quote_summon(prompt: &str) -> bool {
    let cleaned = prompt.replace(PURE_QUOTE_PLACEHOLDER, "");
    for part in parse_at_parts(&cleaned) {
        match part {
            MsgPart::At(_) => {}
            MsgPart::Text(t) => {
                if !t.trim().is_empty() {
                    return false;
                }
            }
            MsgPart::Sticker(_) | MsgPart::Image(_) | MsgPart::Poke(_) => return false,
        }
    }
    true
}

fn resolve_group_quote_target(
    event_msg_id: i32,
    prompt: &str,
    quoted_chain: &[QuotedMessage],
    override_mode: QuoteOverride,
) -> Option<i32> {
    match override_mode {
        QuoteOverride::None => None,
        QuoteOverride::Msg(id) => Some(id),
        QuoteOverride::Auto => {
            if is_pure_quote_summon(prompt) {
                if let Some(orig_id) = quoted_chain.first().and_then(|q| q.msg_id) {
                    return Some(orig_id);
                }
            }
            Some(event_msg_id)
        }
    }
}

fn prepend_reply_segment(msg: Message, quote_msg_id: i32) -> Message {
    let mut out = Message::new();
    out.push_reply(quote_msg_id);
    for seg in msg.into_iter() {
        out.push(seg);
    }
    out
}

fn extract_temp_session_group_id(
    sub_type: &str,
    group_id: Option<i64>,
    original_json: &Value,
) -> Option<i64> {
    if sub_type != "group" {
        return None;
    }
    group_id
        .filter(|&gid| gid > 0)
        .or_else(|| {
            json_i64(original_json.get("sender").and_then(|s| s.get("group_id")))
                .filter(|&gid| gid > 0)
        })
        .or_else(|| json_i64(original_json.get("group_id")).filter(|&gid| gid > 0))
        .or_else(|| json_i64(original_json.get("temp_source")).filter(|&gid| gid > 0))
}

fn temp_session_group_id(event: &MsgEvent) -> Option<i64> {
    if event.is_group() {
        return None;
    }
    extract_temp_session_group_id(&event.sub_type, event.group_id, &event.original_json)
}

fn message_to_onebot_segments(msg: &Message) -> Vec<Value> {
    msg.iter()
        .map(|seg| {
            serde_json::json!({
                "type": seg.kind,
                "data": seg.data,
            })
        })
        .collect()
}

fn dispatch_event_reply(event: &MsgEvent, msg: Message) {
    if let Some(temp_gid) = temp_session_group_id(event) {
        let segments = message_to_onebot_segments(&msg);
        let send_msg = kovi::bot::SendApi::new(
            "send_private_msg",
            serde_json::json!({
                "user_id": event.user_id,
                "group_id": temp_gid,
                "message": segments,
                "auto_escape": false,
            }),
        );
        eprintln!(
            "[reply] [to temp group={temp_gid} user={}]: {}",
            event.user_id,
            compact_preview(&msg.to_human_string(), 160)
        );
        kovi::bot::runtimebot::send_api_request_with_forget(&event.api_tx, send_msg);
    } else {
        event.reply(msg);
    }
}

fn send_reply(event: &MsgEvent, text: &str) {
    let is_group = event.is_group();
    for chunk in split_utf8_chunks(text, 3500) {
        let msg = build_qq_message(&chunk, is_group);
        if is_message_empty(&msg) {
            continue;
        }
        if is_group {
            event.reply(prepend_reply_segment(msg, event.message_id));
        } else {
            dispatch_event_reply(event, msg);
        }
    }
}

const MAX_POKES_PER_REPLY: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PokeScope {
    Group {
        group_id: i64,
        default_user_id: Option<i64>,
    },
    Private {
        peer_user_id: i64,
    },
    Disabled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PokeAction {
    Group { group_id: i64, user_id: i64 },
    Friend { user_id: i64 },
}

fn collect_poke_actions_for_bubble(
    text: &str,
    scope: PokeScope,
    seen_targets: &mut HashSet<i64>,
) -> Vec<PokeAction> {
    if matches!(scope, PokeScope::Disabled) || seen_targets.len() >= MAX_POKES_PER_REPLY {
        return Vec::new();
    }
    let mut actions = Vec::new();
    for part in parse_at_parts(text) {
        let MsgPart::Poke(explicit_qq) = part else {
            continue;
        };
        if seen_targets.len() >= MAX_POKES_PER_REPLY {
            break;
        }
        let explicit_id = explicit_qq.and_then(|s| s.parse::<i64>().ok());
        let action = match scope {
            PokeScope::Group {
                group_id,
                default_user_id,
            } => explicit_id
                .or(default_user_id)
                .map(|user_id| PokeAction::Group { group_id, user_id }),
            PokeScope::Private { peer_user_id } => match explicit_id {
                None => Some(PokeAction::Friend {
                    user_id: peer_user_id,
                }),
                Some(uid) if uid == peer_user_id => Some(PokeAction::Friend { user_id: uid }),
                Some(other) => {
                    eprintln!(
                        "[poke] ignored cross-user poke target {other} in private chat with {peer_user_id}"
                    );
                    None
                }
            },
            PokeScope::Disabled => None,
        };
        if let Some(act) = action {
            let uid = match act {
                PokeAction::Group { user_id, .. } | PokeAction::Friend { user_id } => user_id,
            };
            if seen_targets.insert(uid) {
                actions.push(act);
            }
        }
    }
    actions
}

async fn dispatch_poke_action(bot: &RuntimeBot, action: PokeAction) {
    let (api, params, desc) = match action {
        PokeAction::Group { group_id, user_id } => (
            "group_poke",
            serde_json::json!({ "group_id": group_id, "user_id": user_id }),
            format!("group={group_id} user={user_id}"),
        ),
        PokeAction::Friend { user_id } => (
            "friend_poke",
            serde_json::json!({ "user_id": user_id }),
            format!("friend user={user_id}"),
        ),
    };
    match tokio::time::timeout(Duration::from_secs(4), bot.send_api_return(api, params)).await {
        Ok(Ok(resp)) if resp.retcode == 0 => {
            eprintln!("[poke] ok ({api} {desc})");
        }
        Ok(Ok(resp)) => {
            eprintln!(
                "[poke] api failed ({api} {desc}): retcode={} status={}",
                resp.retcode, resp.status
            );
        }
        Ok(Err(err)) => {
            eprintln!("[poke] send error ({api} {desc}): {err:?}");
        }
        Err(_) => {
            eprintln!("[poke] timed out ({api} {desc})");
        }
    }
}

const GROUP_FORWARD_SEND_TIMEOUT: Duration = Duration::from_secs(12);

fn bot_login_identity_cache() -> &'static std::sync::Mutex<Option<(i64, String)>> {
    static CACHE: OnceLock<std::sync::Mutex<Option<(i64, String)>>> = OnceLock::new();
    CACHE.get_or_init(|| std::sync::Mutex::new(None))
}

async fn resolve_bot_forward_identity(bot: &RuntimeBot, fallback_self_id: i64) -> (i64, String) {
    if let Some((uid, name)) = bot_login_identity_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
    {
        if uid > 0 && !name.is_empty() {
            return (uid, name);
        }
    }
    if let Ok(Ok(resp)) = tokio::time::timeout(Duration::from_secs(3), bot.get_login_info()).await {
        if resp.retcode == 0 {
            let uid = json_i64(resp.data.get("user_id"))
                .filter(|&v| v > 0)
                .unwrap_or(fallback_self_id);
            let name = resp
                .data
                .get("nickname")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("madoka")
                .to_string();
            if uid > 0 {
                *bot_login_identity_cache()
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()) = Some((uid, name.clone()));
                return (uid, name);
            }
        }
    }
    (fallback_self_id.max(0), "madoka".to_string())
}

fn visible_text_chars(messages: &[&Message]) -> usize {
    messages
        .iter()
        .flat_map(|m| m.iter())
        .filter(|seg| seg.kind == "text")
        .filter_map(|seg| seg.data.get("text").and_then(|v| v.as_str()))
        .map(|t| t.chars().count())
        .sum()
}

fn should_fold_group_reply(messages: &[&Message], threshold: Option<usize>) -> bool {
    let Some(limit) = threshold.filter(|&n| n > 0) else {
        return false;
    };
    if messages.is_empty() {
        return false;
    }
    visible_text_chars(messages) >= limit
}

fn format_group_forward_threshold_hint(threshold: Option<usize>) -> Option<String> {
    let n = threshold.filter(|&v| v > 0)?;
    Some(format!(
        "[群聊长度提示：本群回复总字数达到 {n} 字会自动折叠为合并转发；非必须长篇展开的场景尽量控制在 {n} 字以内直出]\n"
    ))
}

fn build_group_forward_payload(
    group_id: i64,
    self_id: i64,
    nickname: &str,
    messages: &[&Message],
) -> Value {
    let uin = self_id.to_string();
    let display_name = {
        let trimmed = nickname.trim();
        if trimmed.is_empty() {
            "madoka"
        } else {
            trimmed
        }
    };
    let nodes: Vec<Value> = messages
        .iter()
        .filter(|m| !is_message_empty(m))
        .map(|m| {
            serde_json::json!({
                "type": "node",
                "data": {
                    "user_id": uin,
                    "uin": uin,
                    "nickname": display_name,
                    "name": display_name,
                    "content": message_to_onebot_segments(m),
                }
            })
        })
        .collect();
    serde_json::json!({
        "group_id": group_id,
        "messages": nodes,
    })
}

async fn try_send_group_forward_reply(
    bot: &RuntimeBot,
    group_id: i64,
    fallback_self_id: i64,
    messages: &[&Message],
    threshold: usize,
    text_chars: usize,
) -> bool {
    let (self_id, nickname) = resolve_bot_forward_identity(bot, fallback_self_id).await;
    let payload = build_group_forward_payload(group_id, self_id, &nickname, messages);
    let node_count = payload
        .get("messages")
        .and_then(|v| v.as_array())
        .map_or(0, Vec::len);
    if node_count == 0 {
        return false;
    }
    match tokio::time::timeout(
        GROUP_FORWARD_SEND_TIMEOUT,
        bot.send_api_return("send_group_forward_msg", payload),
    )
    .await
    {
        Ok(Ok(resp)) if resp.retcode == 0 => {
            eprintln!(
                "[forward-reply] ok (group={group_id} nodes={node_count} text_chars={text_chars} threshold={threshold})"
            );
            true
        }
        Ok(Ok(resp)) => {
            eprintln!(
                "[forward-reply] api failed (group={group_id} nodes={node_count}): retcode={} status={}; falling back to normal bubbles",
                resp.retcode, resp.status
            );
            false
        }
        Ok(Err(err)) => {
            eprintln!(
                "[forward-reply] send error (group={group_id} nodes={node_count}): {err:?}; falling back to normal bubbles"
            );
            false
        }
        Err(_) => {
            eprintln!(
                "[forward-reply] timed out (group={group_id} nodes={node_count}); falling back to normal bubbles"
            );
            false
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn send_reply_bubbles(
    bot: &RuntimeBot,
    event: &MsgEvent,
    text: &str,
    image_policy: &LocalImagePolicy,
    quote_target: Option<i32>,
    short_mode: bool,
    group_forward_threshold: Option<usize>,
    default_poke_uid: Option<i64>,
    cancel_rx: &mut watch::Receiver<bool>,
) {
    let bubbles = split_reply_bubbles_with_mode(text, short_mode);
    if bubbles.is_empty() {
        return;
    }
    let is_group = event.is_group();
    let is_temp_session = temp_session_group_id(event).is_some();
    let stickers_dir = stickers_dir_path();
    let mut remaining_images = image_policy.max_images_per_reply;
    let poke_scope = if let Some(gid) = event.group_id.filter(|_| is_group) {
        PokeScope::Group {
            group_id: gid,
            default_user_id: Some(default_poke_uid.unwrap_or(event.user_id)),
        }
    } else if !is_group && !is_temp_session {
        PokeScope::Private {
            peer_user_id: event.user_id,
        }
    } else {
        PokeScope::Disabled
    };
    let mut seen_poke_targets: HashSet<i64> = HashSet::new();
    let mut prepared: Vec<(String, Vec<Message>, Vec<PokeAction>)> =
        Vec::with_capacity(bubbles.len());
    for bubble in bubbles {
        let mut msgs = Vec::new();
        for chunk in split_utf8_chunks(&bubble, 3500) {
            let msg = build_qq_message_with_policy(
                &chunk,
                is_group,
                &stickers_dir,
                image_policy,
                &mut remaining_images,
            );
            if !is_message_empty(&msg) {
                msgs.push(msg);
            }
        }
        let poke_actions =
            collect_poke_actions_for_bubble(&bubble, poke_scope, &mut seen_poke_targets);
        prepared.push((bubble, msgs, poke_actions));
    }

    if is_group {
        if let (Some(gid), Some(threshold)) = (
            event.group_id,
            group_forward_threshold.filter(|&n| n > 0),
        ) {
            let flat_msgs: Vec<&Message> = prepared
                .iter()
                .flat_map(|(_, msgs, _)| msgs.iter())
                .collect();
            if should_fold_group_reply(&flat_msgs, Some(threshold)) {
                if is_cancelled(cancel_rx) {
                    return;
                }
                let text_chars = visible_text_chars(&flat_msgs);
                if try_send_group_forward_reply(
                    bot,
                    gid,
                    event.self_id,
                    &flat_msgs,
                    threshold,
                    text_chars,
                )
                .await
                {
                    for (_, _, poke_actions) in &prepared {
                        for &action in poke_actions {
                            if is_cancelled(cancel_rx) {
                                return;
                            }
                            dispatch_poke_action(bot, action).await;
                        }
                    }
                    return;
                }
            }
        }
    }

    let mut sent_any = false;
    for (idx, (bubble, msgs, poke_actions)) in prepared.into_iter().enumerate() {
        if is_cancelled(cancel_rx) {
            return;
        }
        if idx > 0 {
            if !is_group && !is_temp_session {
                bot.send_api(
                    "set_input_status",
                    serde_json::json!({ "user_id": event.user_id, "event_type": 1 }),
                );
            }
            let pause = Duration::from_millis(bubble_pause_ms_with_mode(&bubble, short_mode));
            tokio::select! {
                biased;
                _ = wait_cancelled(cancel_rx) => return,
                _ = tokio::time::sleep(pause) => {}
            }
            if is_cancelled(cancel_rx) {
                return;
            }
        }
        for msg in msgs {
            if is_group && !sent_any {
                if let Some(qid) = quote_target {
                    event.reply(prepend_reply_segment(msg, qid));
                } else {
                    event.reply(msg);
                }
            } else {
                dispatch_event_reply(event, msg);
            }
            sent_any = true;
        }
        for action in poke_actions {
            if is_cancelled(cancel_rx) {
                return;
            }
            dispatch_poke_action(bot, action).await;
        }
    }
}

fn is_noreply_response(text: &str) -> bool {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower == "[[noreply]]" {
        return true;
    }
    if lower.contains("[[noreply]]") {
        let stripped = lower.replace("[[noreply]]", "");
        return stripped
            .chars()
            .all(|c| c.is_whitespace() || matches!(c, '。' | '.' | '!' | '！' | '`' | '"' | '\''));
    }
    false
}

/// Remove standalone `[[noreply]]` lines that may leak at the end of a real reply
/// (e.g. if a background task notification woke the planner after the real answer).
fn strip_stray_noreply_lines(text: &str) -> String {
    let kept: Vec<&str> = text
        .lines()
        .filter(|line| !is_noreply_response(line))
        .collect();
    kept.join("\n").trim().to_string()
}

fn strip_xml_thought_blocks(text: &str) -> (String, bool) {
    let mut cur = text.to_string();
    let mut changed = false;
    for tag in ["thought", "thinking", "internal_monologue"] {
        let open = format!("<{tag}>");
        let close = format!("</{tag}>");
        loop {
            let lower = cur.to_ascii_lowercase();
            let Some(start) = lower.find(&open) else {
                break;
            };
            if let Some(rel_end) = lower[start + open.len()..].find(&close) {
                let end = start + open.len() + rel_end + close.len();
                let mut next = String::with_capacity(cur.len());
                next.push_str(&cur[..start]);
                next.push_str(&cur[end..]);
                cur = next;
                changed = true;
            } else {
                // Unclosed thought tag: if non-empty real text precedes it, drop the leaked tail.
                let prefix = cur[..start].trim();
                if !prefix.is_empty() {
                    cur = prefix.to_string();
                    changed = true;
                }
                break;
            }
        }
    }
    (cur.trim().to_string(), changed)
}

fn is_cot_checklist_line(trimmed_lower: &str) -> bool {
    let is_bullet = trimmed_lower.starts_with("- ") || trimmed_lower.starts_with("* ");
    if !is_bullet {
        return false;
    }
    let body = trimmed_lower[2..].trim();
    const PATTERNS: &[&str] = &[
        "any `。`",
        "any 。",
        "any period",
        "any markdown",
        "any ai clich",
        "any clich",
        "no markdown",
        "no period",
        "no trailing",
        "no clich",
        "no ai clich",
        "triggers? none",
        "none!",
        "clean!",
        "check:",
    ];
    PATTERNS.iter().any(|p| body.contains(p))
}

fn is_cot_strong_line(trimmed_lower: &str) -> bool {
    const DIRECT_PREFIXES: &[&str] = &[
        "check every single word",
        "check every word",
        "catch that clich",
        "let's re-verify",
        "let me re-verify",
        "let's double-check",
        "let me double-check",
        "self-check:",
        "style check:",
        "tone check:",
        "cliché check:",
        "cliche check:",
        "final check:",
        "quick check:",
        "good thing i always scan",
    ];
    if DIRECT_PREFIXES.iter().any(|p| trimmed_lower.starts_with(p)) {
        return true;
    }
    if trimmed_lower.contains("catch that clich")
        || trimmed_lower.contains("check every single word")
        || trimmed_lower.contains("good thing i always scan before outputting")
    {
        return true;
    }
    let wait_prefix = trimmed_lower.starts_with("wait —")
        || trimmed_lower.starts_with("wait –")
        || trimmed_lower.starts_with("wait - ")
        || trimmed_lower.starts_with("wait, stop")
        || trimmed_lower.starts_with("wait! stop")
        || trimmed_lower.starts_with("wait!! ")
        || trimmed_lower.starts_with("wait... ");
    if wait_prefix {
        const WAIT_CUES: &[&str] = &[
            "stop",
            "catch",
            "i just wrote",
            "i wrote",
            "clich",
            "markdown",
            "period",
            "replace ",
            "re-verify",
            "let me fix",
            "let's fix",
            "rewrite",
        ];
        if WAIT_CUES.iter().any(|c| trimmed_lower.contains(c)) {
            return true;
        }
    }
    false
}

fn find_last_cot_handoff_end(tail: &str) -> Option<usize> {
    let lower = tail.to_ascii_lowercase();
    const MARKERS: &[&str] = &[
        "ready!",
        "final reply:",
        "final response:",
        "final version:",
        "final output:",
        "revised reply:",
        "revised version:",
        "send this:",
    ];
    let mut best_end: Option<usize> = None;
    for marker in MARKERS {
        if let Some(pos) = lower.rfind(marker) {
            let line_start = lower[..pos].rfind('\n').map_or(0, |i| i + 1);
            let before_on_line = lower[line_start..pos].trim();
            if before_on_line.is_empty() {
                let end = pos + marker.len();
                if best_end.map_or(true, |cur| end > cur) {
                    best_end = Some(end);
                }
            }
        }
    }
    best_end
}

fn extract_reverify_paragraph(tail: &str) -> Option<String> {
    let lower = tail.to_ascii_lowercase();
    let marker_pos = lower
        .find("let's re-verify:")
        .or_else(|| lower.find("let me re-verify:"))?;
    let after_marker = &tail[marker_pos..];
    let nl = after_marker.find('\n')?;
    let rest = after_marker[nl + 1..].trim_start_matches(['\r', '\n']);
    let mut out_lines = Vec::new();
    for line in rest.lines() {
        let t = line.trim();
        let tl = t.to_ascii_lowercase();
        if t.is_empty() && !out_lines.is_empty() {
            break;
        }
        if is_cot_strong_line(&tl) || is_cot_checklist_line(&tl) || tl.starts_with("ready!") {
            break;
        }
        if !t.is_empty() {
            out_lines.push(line);
        }
    }
    let joined = out_lines.join("\n").trim().to_string();
    if joined.is_empty() {
        None
    } else {
        Some(joined)
    }
}

/// Pre-send guard against mid-stream leaked model chain-of-thought / English self-check blocks
/// (e.g. `Wait — STOP!! CATCH THAT CLICHÉ!! ... Check every single word: ... Ready!<final>`).
/// Requires unmistakable CoT self-audit signatures so normal bilingual/code replies are untouched.
fn strip_leaked_cot(text: &str) -> (String, bool) {
    let (after_xml, xml_changed) = strip_xml_thought_blocks(text);
    if after_xml.is_empty() {
        return (after_xml, xml_changed);
    }

    let mut cot_start_byte: Option<usize> = None;
    let mut strong_hits = 0usize;
    let mut checklist_hits = 0usize;
    let mut unmistakable = false;
    let mut offset = 0usize;

    for raw_line in after_xml.split_inclusive('\n') {
        let trimmed = raw_line.trim();
        let lower = trimmed.to_ascii_lowercase();
        let strong = is_cot_strong_line(&lower);
        let checklist = is_cot_checklist_line(&lower);
        if strong {
            strong_hits += 1;
            if cot_start_byte.is_none() {
                cot_start_byte = Some(offset);
            }
            if lower.contains("catch that clich")
                || lower.contains("check every single word")
                || lower.contains("good thing i always scan")
            {
                unmistakable = true;
            }
        } else if checklist {
            checklist_hits += 1;
            if cot_start_byte.is_none() {
                cot_start_byte = Some(offset);
            }
            if lower.contains("any `。`")
                || lower.contains("any markdown?")
                || lower.contains("any ai clich")
            {
                unmistakable = true;
            }
        }
        offset += raw_line.len();
    }

    let has_cot_leak = unmistakable || (strong_hits >= 2) || (strong_hits >= 1 && checklist_hits >= 1) || checklist_hits >= 2;
    let Some(start_byte) = cot_start_byte.filter(|_| has_cot_leak) else {
        return (after_xml, xml_changed);
    };

    let tail = &after_xml[start_byte..];
    if let Some(handoff_end) = find_last_cot_handoff_end(tail) {
        let after_handoff = tail[handoff_end..].trim();
        if !after_handoff.is_empty() {
            let first_line_low = after_handoff
                .lines()
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            if !is_cot_strong_line(&first_line_low) && !is_cot_checklist_line(&first_line_low) {
                return (after_handoff.to_string(), true);
            }
        }
    }

    if let Some(revised) = extract_reverify_paragraph(tail) {
        return (revised, true);
    }

    let before = after_xml[..start_byte].trim();
    if !before.is_empty() {
        return (before.to_string(), true);
    }

    (after_xml, xml_changed)
}

fn notify_owners(ctx: &AppCtx, bot: &RuntimeBot, text: &str) {
    let mut owners: Vec<i64> = ctx.cfg.owner_qq.iter().copied().collect();
    owners.sort_unstable();
    for owner_id in owners {
        bot.send_private_msg(owner_id, text);
    }
}

fn format_user_label(nickname: Option<&str>, user_id: i64) -> String {
    let uid_str = user_id.to_string();
    match nickname.map(str::trim).filter(|s| !s.is_empty() && *s != uid_str) {
        Some(name) => format!("{name}（{user_id}）"),
        None => format!("QQ {user_id}"),
    }
}

fn format_group_label(group_name: Option<&str>, group_id: i64) -> String {
    match group_name.map(str::trim).filter(|s| !s.is_empty()) {
        Some(name) => format!("「{name}」（{group_id}）"),
        None => format!("{group_id}"),
    }
}

async fn fetch_stranger_nickname(bot: &RuntimeBot, user_id: i64, no_cache: bool) -> Option<String> {
    let resp = tokio::time::timeout(
        Duration::from_secs(3),
        bot.get_stranger_info(user_id, no_cache),
    )
    .await
    .ok()?
    .ok()?;
    if resp.retcode != 0 {
        return None;
    }
    let uid_str = user_id.to_string();
    resp.data
        .get("remark")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != uid_str)
        .or_else(|| {
            resp.data
                .get("nickname")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty() && *s != uid_str)
        })
        .map(str::to_string)
}

async fn resolve_user_label(bot: &RuntimeBot, user_id: i64, hint: Option<&str>) -> String {
    let uid_str = user_id.to_string();
    if let Some(name) = hint.map(str::trim).filter(|s| !s.is_empty() && *s != uid_str) {
        return format_user_label(Some(name), user_id);
    }
    if user_id > 0 {
        if let Some(nick) = fetch_stranger_nickname(bot, user_id, false).await {
            return format_user_label(Some(&nick), user_id);
        }
        if let Some(nick) = fetch_stranger_nickname(bot, user_id, true).await {
            return format_user_label(Some(&nick), user_id);
        }
    }
    format_user_label(None, user_id)
}

async fn fetch_group_name(bot: &RuntimeBot, group_id: i64, no_cache: bool) -> Option<String> {
    let resp = tokio::time::timeout(
        Duration::from_secs(3),
        bot.get_group_info(group_id, no_cache),
    )
    .await
    .ok()?
    .ok()?;
    if resp.retcode != 0 {
        return None;
    }
    resp.data
        .get("group_name")
        .or_else(|| resp.data.get("groupName"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

const GROUP_NAME_CACHE_TTL: Duration = Duration::from_secs(24 * 60 * 60);

struct GroupNameCache {
    entries: StdMutex<HashMap<i64, (String, Instant)>>,
    ttl: Duration,
}

impl GroupNameCache {
    fn new(ttl: Duration) -> Self {
        Self {
            entries: StdMutex::new(HashMap::new()),
            ttl,
        }
    }

    fn get_fresh(&self, group_id: i64, now: Instant) -> Option<String> {
        let guard = self.entries.lock().ok()?;
        let (name, fetched_at) = guard.get(&group_id)?;
        if now.saturating_duration_since(*fetched_at) < self.ttl {
            Some(name.clone())
        } else {
            None
        }
    }

    fn get_stale(&self, group_id: i64) -> Option<String> {
        let guard = self.entries.lock().ok()?;
        guard.get(&group_id).map(|(name, _)| name.clone())
    }

    fn put(&self, group_id: i64, name: String, now: Instant) {
        if let Ok(mut guard) = self.entries.lock() {
            guard.insert(group_id, (name, now));
        }
    }
}

fn group_name_cache() -> &'static GroupNameCache {
    static CACHE: OnceLock<GroupNameCache> = OnceLock::new();
    CACHE.get_or_init(|| GroupNameCache::new(GROUP_NAME_CACHE_TTL))
}

async fn resolve_group_name_and_label(bot: &RuntimeBot, group_id: i64) -> (Option<String>, String) {
    if group_id > 0 {
        let now = Instant::now();
        let cache = group_name_cache();
        if let Some(name) = cache.get_fresh(group_id, now) {
            let label = format_group_label(Some(&name), group_id);
            return (Some(name), label);
        }
        // Cache miss or 24h TTL expired: fetch live group_name from QQ servers first
        // so group renames are picked up without polling on every message, falling back
        // to Snowluma's local cache or stale entry on transient failures.
        if let Some(name) = fetch_group_name(bot, group_id, true).await {
            cache.put(group_id, name.clone(), Instant::now());
            let label = format_group_label(Some(&name), group_id);
            return (Some(name), label);
        }
        if let Some(name) = fetch_group_name(bot, group_id, false).await {
            cache.put(group_id, name.clone(), Instant::now());
            let label = format_group_label(Some(&name), group_id);
            return (Some(name), label);
        }
        if let Some(name) = cache.get_stale(group_id) {
            let label = format_group_label(Some(&name), group_id);
            return (Some(name), label);
        }
    }
    (None, format_group_label(None, group_id))
}

async fn resolve_group_label(bot: &RuntimeBot, group_id: i64) -> String {
    resolve_group_name_and_label(bot, group_id).await.1
}

fn save_pending_request(
    request_type: &str,
    sub_type: &str,
    user_id: i64,
    group_id: Option<i64>,
    user_label: &str,
    group_label: Option<&str>,
    comment: &str,
    flag: &str,
) {
    if flag.is_empty() {
        return;
    }
    let path = CTX
        .get()
        .map(|ctx| ctx.cfg.pending_requests_path())
        .unwrap_or_else(|| default_state_dir().join("pending_requests.json"));
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let mut list: Vec<Value> = std::fs::read_to_string(&path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default();
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    list.push(serde_json::json!({
        "time": ts,
        "request_type": request_type,
        "sub_type": sub_type,
        "user_id": user_id,
        "user_label": user_label,
        "group_id": group_id,
        "group_label": group_label,
        "comment": comment,
        "flag": flag,
    }));
    if list.len() > 30 {
        let drop_n = list.len() - 30;
        list.drain(0..drop_n);
    }
    if let Ok(serialized) = serde_json::to_string_pretty(&list) {
        let _ = std::fs::write(&path, serialized);
    }
}

async fn handle_request(ctx: Arc<AppCtx>, bot: Arc<RuntimeBot>, event: Arc<RequestEvent>) {
    let json = &event.original_json;
    let user_id = json.get("user_id").and_then(|v| v.as_i64()).unwrap_or(0);
    let flag = json
        .get("flag")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();
    let comment = json
        .get("comment")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();

    match event.request_type.as_str() {
        "group" => {
            let sub_type = json
                .get("sub_type")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim();
            let group_id = json.get("group_id").and_then(|v| v.as_i64()).unwrap_or(0);
            if sub_type == "invite" {
                if ctx.cfg.is_owner(user_id) && !flag.is_empty() {
                    bot.set_group_add_request(
                        flag,
                        AddRequestType::SubType("invite"),
                        true,
                        "",
                    );
                    let mut group_label = resolve_group_label(&bot, group_id).await;
                    if group_label == group_id.to_string() {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        group_label = resolve_group_label(&bot, group_id).await;
                    }
                    let msg = format!("收到你拉我进群 {group_label} 的邀请啦，我已经点同意进去咯");
                    notify_owners(&ctx, &bot, &msg);
                } else {
                    let group_label = resolve_group_label(&bot, group_id).await;
                    let user_label = resolve_user_label(&bot, user_id, None).await;
                    save_pending_request(
                        "group",
                        sub_type,
                        user_id,
                        Some(group_id),
                        &user_label,
                        Some(&group_label),
                        comment,
                        flag,
                    );
                    let mut msg = format!(
                        "{user_label} 拉我进群 {group_label}，我先没自己点同意，要进的话告诉我一声呀"
                    );
                    if !comment.is_empty() {
                        msg.push_str(&format!("\n附言：{comment}"));
                    }
                    notify_owners(&ctx, &bot, &msg);
                }
            } else if sub_type == "add" {
                if flag.is_empty() || comment.is_empty() {
                    if ctx.cfg.has_group_join_rules_for_group(group_id) {
                        eprintln!(
                            "[group_join] push event missing flag/comment for group={group_id} user={user_id}, sweeping group system inbox"
                        );
                        let handled =
                            sweep_pending_group_join_requests_query(&ctx, &bot, Some(group_id))
                                .await;
                        if handled == 0 {
                            tokio::time::sleep(Duration::from_millis(1500)).await;
                            let _ = sweep_pending_group_join_requests_query(
                                &ctx,
                                &bot,
                                Some(group_id),
                            )
                            .await;
                        }
                    }
                } else {
                    let _ = process_group_add_request(
                        &ctx,
                        &bot,
                        group_id,
                        user_id,
                        sub_type,
                        comment,
                        flag,
                    )
                    .await;
                }
            }
        }
        "friend" => {
            if user_id > 0 && !comment.is_empty() {
                let mut map = ctx
                    .recent_friend_comments
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let now = Instant::now();
                map.retain(|_, (_, ts)| now.duration_since(*ts) < Duration::from_secs(86400));
                map.insert(user_id, (comment.to_string(), now));
            }
            let user_label = resolve_user_label(&bot, user_id, None).await;
            save_pending_request(
                "friend",
                "",
                user_id,
                None,
                &user_label,
                None,
                comment,
                flag,
            );
            let mut msg = format!("刚刚 {user_label} 申请加我好友");
            if !comment.is_empty() {
                msg.push_str(&format!("\n验证消息：{comment}"));
            }
            msg.push_str("\n我先没点通过，要加的话跟我说一声就好");
            notify_owners(&ctx, &bot, &msg);
        }
        _ => {}
    }
}

async fn fetch_pending_group_request_flags(bot: &RuntimeBot, group_id: i64) -> Option<HashSet<String>> {
    let resp = tokio::time::timeout(
        Duration::from_secs(5),
        bot.send_api_return(
            "get_group_system_msg",
            serde_json::json!({
                "group_id": group_id,
                "only_pending": true,
                "count": 100
            }),
        ),
    )
    .await
    .ok()?
    .ok()?;
    if resp.retcode != 0 {
        return None;
    }
    let arr = resp.data.as_array()?;
    let flags = arr
        .iter()
        .filter(|it| !it.get("checked").and_then(|v| v.as_bool()).unwrap_or(false))
        .filter_map(|it| it.get("flag").and_then(|v| v.as_str()))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    Some(flags)
}

#[allow(clippy::too_many_arguments)]
async fn execute_group_join_action(
    ctx: &Arc<AppCtx>,
    bot: &Arc<RuntimeBot>,
    group_id: i64,
    user_id: i64,
    sub_type: &str,
    flag: &str,
    action: GroupJoinAction,
    reason: &str,
    rule_name: &str,
    notify_owners_flag: bool,
    comment: &str,
    check_still_pending: bool,
) {
    let approve = match action {
        GroupJoinAction::Approve => true,
        GroupJoinAction::Reject => false,
        GroupJoinAction::Hold => return,
    };

    if check_still_pending {
        if let Some(pending_flags) = fetch_pending_group_request_flags(bot, group_id).await {
            if !pending_flags.contains(flag) {
                eprintln!(
                    "[group_join] skipped already-handled request group={group_id} user={user_id} rule={rule_name:?} flag={flag}"
                );
                return;
            }
        }
    }

    let reject_reason = if approve { "" } else { reason };
    let res = tokio::time::timeout(
        Duration::from_secs(10),
        bot.send_api_return(
            "set_group_add_request",
            serde_json::json!({
                "flag": flag,
                "sub_type": if sub_type.is_empty() { "add" } else { sub_type },
                "approve": approve,
                "reason": reject_reason,
            }),
        ),
    )
    .await;

    let action_word = if approve { "approve" } else { "reject" };
    match res {
        Ok(Ok(api_ret)) if api_ret.retcode == 0 => {
            eprintln!(
                "[group_join] {action_word} OK group={group_id} user={user_id} rule={rule_name:?} reason={reject_reason:?}"
            );
            if notify_owners_flag {
                let group_label = resolve_group_label(bot, group_id).await;
                let user_label = if user_id > 0 {
                    resolve_user_label(bot, user_id, None).await
                } else {
                    "申请人".to_string()
                };
                let answer = extract_join_answer(comment);
                let mut note = if approve {
                    format!("已按规则「{rule_name}」通过 {user_label} 加入 {group_label}")
                } else if reject_reason.is_empty() {
                    format!("已按规则「{rule_name}」拒绝 {user_label} 加入 {group_label}")
                } else {
                    format!(
                        "已按规则「{rule_name}」拒绝 {user_label} 加入 {group_label}（理由：{reject_reason}）"
                    )
                };
                if !answer.is_empty() {
                    note.push_str(&format!("\n验证答案：{answer}"));
                }
                notify_owners(ctx, bot, &note);
            }
        }
        Ok(Ok(api_ret)) => {
            eprintln!(
                "[group_join] {action_word} returned retcode={} status={} group={group_id} user={user_id} rule={rule_name:?} data={}",
                api_ret.retcode, api_ret.status, api_ret.data
            );
        }
        Ok(Err(api_err)) => {
            eprintln!(
                "[group_join] {action_word} API error retcode={} status={} group={group_id} user={user_id} rule={rule_name:?}",
                api_err.retcode, api_err.status
            );
        }
        Err(_) => {
            eprintln!(
                "[group_join] {action_word} timed out group={group_id} user={user_id} rule={rule_name:?}"
            );
        }
    }
}

async fn process_group_add_request(
    ctx: &Arc<AppCtx>,
    bot: &Arc<RuntimeBot>,
    group_id: i64,
    user_id: i64,
    sub_type: &str,
    comment: &str,
    flag: &str,
) -> bool {
    if flag.is_empty() || !ctx.cfg.has_group_join_rules_for_group(group_id) {
        return false;
    }

    {
        let queue = ctx
            .group_join_queue
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if queue.is_seen(flag) {
            return false;
        }
    }

    let group_name = if ctx.cfg.group_join_rules_need_group_name_for_group(group_id) {
        resolve_group_name_and_label(bot, group_id).await.0
    } else {
        None
    };

    let Some(rule) = ctx
        .cfg
        .match_group_join_rule(group_id, group_name.as_deref(), comment)
    else {
        return false;
    };

    let rule_name = rule.display_name().to_string();
    let answer_preview = compact_preview(&extract_join_answer(comment), 80);

    match rule.action {
        GroupJoinAction::Hold => {
            {
                let mut queue = ctx
                    .group_join_queue
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                queue.mark_seen(flag);
            }
            eprintln!(
                "[group_join] hold group={group_id} user={user_id} rule={rule_name:?} answer={answer_preview:?}"
            );
            if rule.notify_owners {
                let group_label = resolve_group_label(bot, group_id).await;
                let user_label = if user_id > 0 {
                    resolve_user_label(bot, user_id, None).await
                } else {
                    "申请人".to_string()
                };
                save_pending_request(
                    "group",
                    sub_type,
                    user_id,
                    Some(group_id),
                    &user_label,
                    Some(&group_label),
                    comment,
                    flag,
                );
                let mut msg = format!(
                    "{user_label} 申请加入 {group_label}，按规则「{rule_name}」暂先搁置"
                );
                if !comment.is_empty() {
                    msg.push_str(&format!("\n验证信息：{comment}"));
                }
                notify_owners(ctx, bot, &msg);
            }
            true
        }
        GroupJoinAction::Approve | GroupJoinAction::Reject if rule.delay_secs == 0 => {
            {
                let mut queue = ctx
                    .group_join_queue
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                queue.mark_seen(flag);
            }
            eprintln!(
                "[group_join] immediate {:?} group={group_id} user={user_id} rule={rule_name:?} answer={answer_preview:?}",
                rule.action
            );
            execute_group_join_action(
                ctx,
                bot,
                group_id,
                user_id,
                sub_type,
                flag,
                rule.action,
                &rule.reason,
                &rule_name,
                rule.notify_owners,
                comment,
                false,
            )
            .await;
            true
        }
        GroupJoinAction::Approve | GroupJoinAction::Reject => {
            let now = now_unix_secs();
            let scheduled = ScheduledGroupJoin {
                flag: flag.to_string(),
                sub_type: if sub_type.is_empty() {
                    "add".to_string()
                } else {
                    sub_type.to_string()
                },
                group_id,
                user_id,
                rule_name: rule_name.clone(),
                action: rule.action,
                reason: rule.reason.clone(),
                notify_owners: rule.notify_owners,
                comment: comment.to_string(),
                created_at: now,
                execute_at: now.saturating_add(rule.delay_secs),
            };
            let enqueue_res = {
                let mut queue = ctx
                    .group_join_queue
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                queue.enqueue(scheduled)
            };
            match enqueue_res {
                Ok(true) => {
                    eprintln!(
                        "[group_join] scheduled {:?} in {}s group={group_id} user={user_id} rule={rule_name:?} answer={answer_preview:?}",
                        rule.action, rule.delay_secs
                    );
                    true
                }
                Ok(false) => false,
                Err(e) => {
                    eprintln!("[group_join] failed to persist scheduled join request: {e}");
                    false
                }
            }
        }
    }
}

async fn sweep_pending_group_join_requests_query(
    ctx: &Arc<AppCtx>,
    bot: &Arc<RuntimeBot>,
    group_id_filter: Option<i64>,
) -> usize {
    let mut params = serde_json::json!({
        "only_pending": true,
        "count": 50
    });
    if let Some(gid) = group_id_filter {
        params["group_id"] = serde_json::json!(gid);
    }
    let resp = tokio::time::timeout(
        Duration::from_secs(5),
        bot.send_api_return("get_group_system_msg", params),
    )
    .await;
    let Ok(Ok(api_ret)) = resp else {
        return 0;
    };
    if api_ret.retcode != 0 {
        return 0;
    }
    let Some(items) = api_ret.data.as_array() else {
        return 0;
    };
    let mut handled = 0usize;
    for item in items {
        if item.get("checked").and_then(|v| v.as_bool()).unwrap_or(false) {
            continue;
        }
        let invitor = item.get("invitor_uin").and_then(|v| v.as_i64()).unwrap_or(0);
        if invitor != 0 {
            continue;
        }
        let item_gid = item
            .get("group_id")
            .and_then(|v| v.as_i64())
            .or(group_id_filter)
            .unwrap_or(0);
        if item_gid <= 0 {
            continue;
        }
        let flag = item
            .get("flag")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim();
        if flag.is_empty() {
            continue;
        }
        let requester_uin = item
            .get("requester_uin")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let comment = item
            .get("message")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim();
        if process_group_add_request(ctx, bot, item_gid, requester_uin, "add", comment, flag).await
        {
            handled += 1;
        }
    }
    handled
}

async fn sweep_pending_group_join_requests(ctx: &Arc<AppCtx>, bot: &Arc<RuntimeBot>) {
    if !ctx.cfg.has_any_group_join_rules() {
        return;
    }
    let has_non_explicit = ctx
        .cfg
        .group_join_rules
        .iter()
        .any(|r| r.enabled && r.groups.is_empty());
    if has_non_explicit {
        let _ = sweep_pending_group_join_requests_query(ctx, bot, None).await;
        return;
    }
    for group_id in ctx.cfg.explicit_group_join_rule_groups() {
        let _ = sweep_pending_group_join_requests_query(ctx, bot, Some(group_id)).await;
    }
}

async fn group_join_scheduler_loop(ctx: Arc<AppCtx>, bot: Arc<RuntimeBot>) {
    tokio::time::sleep(Duration::from_secs(5)).await;
    sweep_pending_group_join_requests(&ctx, &bot).await;

    let mut ticker = tokio::time::interval(Duration::from_secs(5));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut tick_count: u64 = 0;
    loop {
        ticker.tick().await;
        tick_count = tick_count.wrapping_add(1);
        if tick_count % 6 == 0 {
            sweep_pending_group_join_requests(&ctx, &bot).await;
        }
        let now = now_unix_secs();
        let due = {
            let mut queue = ctx
                .group_join_queue
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let _ = queue.prune_expired(now);
            queue.due_items(now)
        };
        for item in due {
            execute_group_join_action(
                &ctx,
                &bot,
                item.group_id,
                item.user_id,
                &item.sub_type,
                &item.flag,
                item.action,
                &item.reason,
                &item.rule_name,
                item.notify_owners,
                &item.comment,
                true,
            )
            .await;
            let mut queue = ctx
                .group_join_queue
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Err(e) = queue.remove_flag(&item.flag) {
                eprintln!("[group_join] failed to remove processed flag {}: {e}", item.flag);
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct InputStatusNotice {
    user_id: i64,
    event_type: i64,
}

fn parse_input_status_notice(notice_type: &str, json: &Value) -> Option<InputStatusNotice> {
    if notice_type != "notify" {
        return None;
    }
    if json.get("sub_type").and_then(|v| v.as_str()) != Some("input_status") {
        return None;
    }
    let user_id = json_i64(json.get("user_id"))?;
    let event_type = json_i64(json.get("event_type")).unwrap_or(1);
    Some(InputStatusNotice {
        user_id,
        event_type,
    })
}

fn apply_typing_signal_to_deadline(
    now: Instant,
    first_at: Instant,
    current_deadline: Instant,
    event_type: i64,
    extend_ms: u64,
    typing_max_ms: u64,
    is_media_only: bool,
) -> Option<Instant> {
    match event_type {
        // 1 = typing, 3 = recording voice
        1 | 3 => {
            let cap = first_at + Duration::from_millis(typing_max_ms);
            let extended = (now + Duration::from_millis(extend_ms)).min(cap);
            if extended > current_deadline {
                Some(extended)
            } else {
                None
            }
        }
        // 0 or 2 = stopped typing (keep gentler floor for media-only batches so switching
        // from photo picker back to keyboard does not prematurely close the burst window)
        0 | 2 => {
            let floor_ms = if is_media_only { 2500 } else { 1600 };
            let quick = now + Duration::from_millis(floor_ms);
            if current_deadline > quick {
                Some(quick)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn is_gray_tip_notice(notice_type: &str, json: &Value) -> bool {
    if notice_type == "gray_tip" {
        return true;
    }
    if notice_type != "notify" {
        return false;
    }
    let sub_type = json
        .get("sub_type")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();
    if sub_type == "input_status" {
        return false;
    }
    if matches!(
        sub_type,
        "poke" | "title" | "honor" | "lucky_king" | "gray_tip"
    ) {
        return true;
    }
    json.get("raw_info")
        .and_then(|v| v.as_array())
        .map(|arr| !arr.is_empty())
        .unwrap_or(false)
}

async fn record_gray_tip_notice_async(payload_json: String) {
    use tokio::io::AsyncWriteExt;

    let mut cmd = tokio::process::Command::new(qqcli_bin_path());
    cmd.arg("record-notice")
        .arg("--stdin")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("[notice] failed to spawn qqcli record-notice: {e}");
            return;
        }
    };

    if let Some(mut stdin) = child.stdin.take() {
        if let Err(e) = stdin.write_all(payload_json.as_bytes()).await {
            eprintln!("[notice] failed writing gray_tip payload to qqcli stdin: {e}");
            return;
        }
        let _ = stdin.shutdown().await;
    }

    match tokio::time::timeout(Duration::from_secs(5), child.wait_with_output()).await {
        Ok(Ok(out)) if out.status.success() => {}
        Ok(Ok(out)) => {
            let err = String::from_utf8_lossy(&out.stderr);
            eprintln!(
                "[notice] qqcli record-notice exited {}: {}",
                out.status,
                err.trim()
            );
        }
        Ok(Err(e)) => {
            eprintln!("[notice] qqcli record-notice wait error: {e}");
        }
        Err(_) => {
            eprintln!("[notice] qqcli record-notice timed out after 5s");
        }
    }
}

fn cancel_group_bursts(ctx: &AppCtx, group_id: i64) -> usize {
    let suffix = format!(":group:{group_id}");
    let mut cancelled = 0usize;
    let mut map = ctx.bursts.lock().unwrap_or_else(|e| e.into_inner());
    for (key, slot) in map.iter_mut() {
        if !key.chat_key.ends_with(&suffix) {
            continue;
        }
        if !slot.items.is_empty() {
            cancelled += slot.items.len();
            slot.items.clear();
            slot.notify.notify_one();
        }
    }
    cancelled
}

async fn is_bot_group_admin_or_owner(bot: &RuntimeBot, group_id: i64, self_id: i64) -> bool {
    if group_id <= 0 || self_id <= 0 {
        return false;
    }
    let resp = tokio::time::timeout(
        Duration::from_millis(1500),
        bot.send_api_return(
            "get_group_member_info",
            serde_json::json!({
                "group_id": group_id,
                "user_id": self_id,
                "no_cache": false,
            }),
        ),
    )
    .await;
    let Ok(Ok(api_ret)) = resp else {
        return false;
    };
    if api_ret.retcode != 0 {
        return false;
    }
    let role = api_ret
        .data
        .get("role")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();
    matches!(role, "owner" | "admin")
}

async fn resolve_group_member_label(bot: &RuntimeBot, group_id: i64, user_id: i64) -> String {
    if group_id > 0 && user_id > 0 {
        if let Ok(Ok(resp)) = tokio::time::timeout(
            Duration::from_secs(2),
            bot.send_api_return(
                "get_group_member_info",
                serde_json::json!({
                    "group_id": group_id,
                    "user_id": user_id,
                    "no_cache": false,
                }),
            ),
        )
        .await
        {
            if resp.retcode == 0 {
                let card = resp
                    .data
                    .get("card")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let nick = resp
                    .data
                    .get("nickname")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                if let Some(name) = card.or(nick) {
                    return format_user_label(Some(name), user_id);
                }
            }
        }
    }
    resolve_user_label(bot, user_id, None).await
}

fn apply_group_ban(ctx: &Arc<AppCtx>, bot: &Arc<RuntimeBot>, notice: &GroupBanNotice) {
    let gid = notice.group_id;
    let (newly_muted, generation) = ctx.group_mutes.record_ban(
        gid,
        notice.kind,
        notice.operator_id,
        notice.duration_secs,
        Instant::now(),
    );
    let abort_summary = ctx.active_turns.abort_group_turns(gid);
    let cancelled_bursts = cancel_group_bursts(ctx, gid);
    let cancelled_proactive = ctx.proactive.cancel_in_flight(gid, "bot muted in group");

    let info = GroupMuteInterruptedInfo {
        had_active_foreground: abort_summary.had_active_foreground,
        interrupted_preview: abort_summary.interrupted_preview,
        interrupted_sender: abort_summary.interrupted_sender,
        cancelled_queued: abort_summary.cancelled_queued,
        cancelled_bursts,
        cancelled_proactive,
    };
    ctx.group_mutes.attach_interrupted_info(gid, info.clone());

    eprintln!(
        "[mute] muted in group={gid} kind={:?} newly_muted={newly_muted} operator={:?} duration={}s aborted_fg={} queued={} bursts={} proactive={}",
        notice.kind,
        notice.operator_id,
        notice.duration_secs,
        info.had_active_foreground,
        info.cancelled_queued,
        info.cancelled_bursts,
        info.cancelled_proactive
    );

    if notice.kind == GroupBanKind::SelfBan
        && notice.duration_secs > 0
        && notice.duration_secs < WHOLE_GROUP_BAN_DURATION_SENTINEL
    {
        let timer_ctx = Arc::clone(ctx);
        let timer_bot = Arc::clone(bot);
        let wait_secs = notice.duration_secs.saturating_add(UNMUTE_EXPIRY_GRACE_SECS);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(wait_secs)).await;
            if let Some(unmute_ev) =
                timer_ctx
                    .group_mutes
                    .record_self_ban_expired(gid, generation, Instant::now())
            {
                eprintln!(
                    "[mute] self-ban timer expired in group={gid} (gen={generation}, waited={wait_secs}s); scheduling recovery evaluation"
                );
                run_group_unmute_turn(timer_ctx, timer_bot, unmute_ev).await;
            }
        });
    }
}

fn handle_notice(ctx: Arc<AppCtx>, bot: Arc<RuntimeBot>, event: Arc<NoticeEvent>) {
    if let Some(ban) =
        parse_group_ban_notice(&event.notice_type, &event.original_json, event.self_id)
    {
        if ban.is_ban {
            match ban.kind {
                GroupBanKind::SelfBan => {
                    apply_group_ban(&ctx, &bot, &ban);
                }
                GroupBanKind::WholeGroupBan => {
                    let task_ctx = Arc::clone(&ctx);
                    let task_bot = Arc::clone(&bot);
                    tokio::spawn(async move {
                        if is_bot_group_admin_or_owner(&task_bot, ban.group_id, ban.self_id).await {
                            eprintln!(
                                "[mute] ignored whole-group ban in group={} because bot is admin/owner",
                                ban.group_id
                            );
                            return;
                        }
                        apply_group_ban(&task_ctx, &task_bot, &ban);
                    });
                }
            }
        } else if let Some(unmute_ev) = ctx.group_mutes.record_lift(
            ban.group_id,
            ban.kind,
            ban.operator_id,
            Instant::now(),
        ) {
            eprintln!(
                "[mute] lifted in group={} kind={:?} operator={:?} elapsed={}s; scheduling recovery evaluation",
                unmute_ev.group_id,
                unmute_ev.kind,
                unmute_ev.operator_id,
                unmute_ev.muted_duration_secs
            );
            let task_ctx = Arc::clone(&ctx);
            let task_bot = Arc::clone(&bot);
            tokio::spawn(async move {
                run_group_unmute_turn(task_ctx, task_bot, unmute_ev).await;
            });
        } else {
            eprintln!(
                "[mute] received lift_ban in group={} kind={:?} (not fully unmuted or not previously muted)",
                ban.group_id, ban.kind
            );
        }
        return;
    }

    if let Some(key) = parse_recall_notice_fields(&event.notice_type, &event.original_json) {
        if let RecallScope::Group(gid) = key.scope {
            ctx.group_context.remove_message(gid, key.message_id);
            ctx.proactive.record_recall(gid, key.message_id);
        }
        if ctx.recalls.mark_recalled(key) {
            eprintln!("[recall] interrupt signal dispatched for {key:?}");
        }
        return;
    }

    if let Some(status) = parse_input_status_notice(&event.notice_type, &event.original_json) {
        eprintln!(
            "[input_status] user={} event_type={}",
            status.user_id, status.event_type
        );
        let now = Instant::now();
        let mut map = ctx.bursts.lock().unwrap_or_else(|e| e.into_inner());
        for (key, slot) in map.iter_mut() {
            if key.user_id != status.user_id || slot.items.is_empty() {
                continue;
            }
            // Private chats only (QQ input_status is private C2C only).
            if !key.chat_key.contains(":private:") {
                continue;
            }
            let is_media_only = slot.items.iter().all(|it| it.is_media_placeholder);
            let (typing_extend_ms, typing_max_ms) = ctx.cfg.peer_debounce_typing_ms(status.user_id);
            if let Some(new_deadline) = apply_typing_signal_to_deadline(
                now,
                slot.first_at,
                slot.deadline,
                status.event_type,
                typing_extend_ms,
                typing_max_ms,
                is_media_only,
            ) {
                slot.deadline = new_deadline;
                slot.notify.notify_one();
                eprintln!(
                    "[burst] adjusted debounce deadline for {} on input_status event_type={}",
                    key.chat_key, status.event_type
                );
            }
        }
        return;
    }

    if is_gray_tip_notice(&event.notice_type, &event.original_json) {
        let sub_type = event
            .original_json
            .get("sub_type")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let group_id = json_i64(event.original_json.get("group_id")).unwrap_or(0);
        let user_id = json_i64(event.original_json.get("user_id")).unwrap_or(0);
        let target_id = json_i64(event.original_json.get("target_id")).unwrap_or(0);
        let has_raw_info = event
            .original_json
            .get("raw_info")
            .and_then(|v| v.as_array())
            .map(|a| !a.is_empty())
            .unwrap_or(false);
        eprintln!(
            "[notice] gray_tip type={} sub_type={} group={} user={} target={} has_raw_info={}",
            event.notice_type, sub_type, group_id, user_id, target_id, has_raw_info
        );
        if let Ok(payload_json) = serde_json::to_string(&event.original_json) {
            tokio::spawn(record_gray_tip_notice_async(payload_json));
        }
    }
}

fn is_auto_friend_greeting(text: &str, recent_comment: Option<&str>) -> bool {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return false;
    }
    if let Some(comment) = recent_comment {
        let c = comment.trim();
        if !c.is_empty() && trimmed == c {
            return true;
        }
    }
    const AUTO_PREFIXES: &[&str] = &[
        "我是来自群",
        "我通过了你的朋友验证请求",
        "我们已经成为好友",
        "以上是打招呼的内容",
        "请求添加你为好友",
        "已添加你为好友",
    ];
    AUTO_PREFIXES.iter().any(|p| trimmed.starts_with(p))
}

async fn handle_message(ctx: Arc<AppCtx>, bot: Arc<RuntimeBot>, event: Arc<MsgEvent>) {
    if event.user_id == event.self_id {
        return;
    }
    if ctx.cfg.is_ignored_user(event.user_id) {
        eprintln!(
            "[ignore] dropped message from ignored user {}",
            event.user_id
        );
        return;
    }
    let is_group = event.is_group();
    if !ctx.cfg.is_allowed(is_group, event.group_id, event.user_id) {
        return;
    }

    let recall_key = recall_key_from_msg(&event);
    let (mut cancel_rx, recall_guard) = ctx.recalls.register(recall_key);
    if is_cancelled(&cancel_rx) {
        eprintln!("[recall] message already recalled before handling: {recall_key:?}");
        return;
    }

    let incoming = parse_incoming_segments(&event);
    if !is_group
        && !ctx.cfg.is_owner(event.user_id)
        && !incoming.has_direct_visual_media()
        && incoming.forward_refs.is_empty()
        && incoming.reply_msg_id.is_none()
    {
        let recent_comment = {
            let mut map = ctx
                .recent_friend_comments
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            map.retain(|_, (_, ts)| now.duration_since(*ts) < Duration::from_secs(86400));
            map.get(&event.user_id).map(|(c, _)| c.clone())
        };
        if is_auto_friend_greeting(&incoming.text, recent_comment.as_deref()) {
            ctx.recent_friend_comments
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&event.user_id);
            eprintln!(
                "[private] ignored QQ auto friend-add greeting from user {}: {}",
                event.user_id,
                compact_preview(&incoming.text, 80)
            );
            return;
        }
    }
    let is_group_muted_now = is_group
        && event
            .group_id
            .is_some_and(|gid| ctx.group_mutes.is_muted(gid));
    let mut quoted = if !is_group_muted_now {
        if let Some(reply_id) = incoming.reply_msg_id {
            tokio::select! {
                biased;
                _ = wait_cancelled(&mut cancel_rx) => {
                    eprintln!("[recall] silently interrupted during quote fetch: {recall_key:?}");
                    return;
                }
                q = fetch_quoted_message(&bot, reply_id) => q,
            }
        } else {
            None
        }
    } else {
        None
    };
    let is_reply_to_bot = quoted
        .as_ref()
        .and_then(|q| q.sender_id)
        .is_some_and(|uid| uid == event.self_id);

    let effective_incoming_text = resolve_effective_incoming_text(
        &incoming.text,
        incoming.is_at_bot,
        !incoming.forward_refs.is_empty(),
        incoming.has_images,
        incoming.has_videos,
        incoming.has_files,
        incoming.has_records,
        quoted.is_some() || incoming.reply_msg_id.is_some(),
    );

    let parsed_cmd = parse_incoming(
        is_group,
        incoming.is_at_bot,
        is_reply_to_bot,
        &effective_incoming_text,
    );

    let proactive_cfg = if is_group {
        event
            .group_id
            .and_then(|gid| ctx.cfg.proactive_reply_config(gid))
    } else {
        None
    };

    if is_group {
        if let Some(gid) = event.group_id {
            let ctx_limit = ctx.cfg.group_context_limit(gid);
            let proactive_need = proactive_cfg
                .as_ref()
                .map(|p| p.clamped_context_messages().saturating_add(16))
                .unwrap_or(0);
            let cap = if ctx_limit.is_some() || proactive_cfg.is_some() {
                ctx_limit
                    .unwrap_or(0)
                    .saturating_mul(2)
                    .max(proactive_need)
                    .max(64)
            } else {
                MIN_GROUP_CONTEXT_RING_CAP
            };
            {
                let summary = summarize_group_context_text(&event, &incoming);
                if !summary.is_empty() {
                    let triggered_by = parsed_cmd.as_ref().map(|_| {
                        let fa = ctx.cfg.has_full_access(event.user_id);
                        chat_scope_key(fa, true, Some(gid), event.user_id)
                    });
                    let sender_name = event
                        .sender
                        .card
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .or_else(|| {
                            event
                                .sender
                                .nickname
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                        })
                        .map(|s| s.to_string())
                        .unwrap_or_else(|| event.user_id.to_string());
                    let reply_hint = quoted
                        .as_ref()
                        .map(|q| {
                            let name = q.sender_name.trim();
                            if !name.is_empty() {
                                name.to_string()
                            } else if let Some(uid) = q.sender_id {
                                uid.to_string()
                            } else {
                                format!("#{}", q.msg_id.unwrap_or(0))
                            }
                        })
                        .or_else(|| incoming.reply_msg_id.map(|id| format!("#{id}")));
                    ctx.group_context.record(
                        gid,
                        cap,
                        i64::from(event.message_id),
                        event.time,
                        event.user_id,
                        sender_name,
                        reply_hint,
                        summary,
                        triggered_by,
                    );
                }
            }
            ctx.proactive
                .observe_message(gid, i64::from(event.message_id));
            if ctx.group_mutes.is_muted(gid) {
                if parsed_cmd.is_some() {
                    eprintln!(
                        "[mute] suppressed incoming group trigger while muted in group={gid} from user={}",
                        event.user_id
                    );
                }
                return;
            }
            cancel_rx = combine_any_cancel(cancel_rx, ctx.group_mutes.cancel_receiver(gid));
        }
    }

    if is_group {
        if let Some(gid) = event.group_id {
            if parsed_cmd.is_none() {
                ctx.loop_guard.observe_bystander(gid, event.user_id);
            } else {
                ctx.proactive
                    .cancel_in_flight(gid, "incoming direct group trigger");
                if !ctx.cfg.has_full_access(event.user_id) {
                    match ctx.loop_guard.evaluate_trigger(
                        gid,
                        event.user_id,
                        incoming.is_at_bot,
                        is_reply_to_bot,
                        effective_incoming_text.chars().count(),
                    ) {
                        LoopDecision::Allow(_) => {}
                        LoopDecision::DropQuoteCooldown {
                            remaining_secs,
                            reason,
                        } => {
                            eprintln!(
                                "[loop-guard] dropped quote-only trigger in group={gid} user={} ({remaining_secs}s left): {reason}",
                                event.user_id
                            );
                            return;
                        }
                        LoopDecision::DropHardBotLoop {
                            remaining_secs,
                            reason,
                        } => {
                            eprintln!(
                                "[loop-guard] dropped hard bot-loop trigger in group={gid} user={} ({remaining_secs}s left): {reason}",
                                event.user_id
                            );
                            return;
                        }
                    }
                }
            }
        }
    }

    let Some(cmd) = parsed_cmd else {
        if is_group {
            if let (Some(gid), Some(p_cfg)) = (event.group_id, proactive_cfg) {
                if !ctx.active_turns.has_active_group(gid) {
                    if let Some(ticket) = ctx.proactive.try_trigger(gid, &p_cfg) {
                        let p_ctx = Arc::clone(&ctx);
                        let p_bot = Arc::clone(&bot);
                        let p_event = Arc::clone(&event);
                        tokio::spawn(async move {
                            run_proactive_banter_turn(p_ctx, p_bot, p_event, gid, p_cfg, ticket)
                                .await;
                        });
                    }
                }
            }
        }
        return;
    };

    if is_cancelled(&cancel_rx) {
        return;
    }

    let mut quoted_chain: Vec<QuotedMessage> = Vec::new();
    if matches!(cmd, Command::Ask(_) | Command::New(Some(_))) {
        if let Some(first_q) = quoted.take() {
            let mut visited: Vec<i32> = Vec::new();
            if let Some(id) = first_q.msg_id {
                visited.push(id);
            }
            let mut next_parent = first_q.reply_msg_id;
            quoted_chain.push(first_q);

            while let Some(parent_id) = next_parent {
                if quoted_chain.len() >= MAX_QUOTE_CHAIN_DEPTH || visited.contains(&parent_id) {
                    break;
                }
                visited.push(parent_id);
                let parent = tokio::select! {
                    biased;
                    _ = wait_cancelled(&mut cancel_rx) => {
                        eprintln!("[recall] silently interrupted during nested quote fetch: {recall_key:?}");
                        return;
                    }
                    q = fetch_quoted_message(&bot, parent_id) => q,
                };
                let Some(parent_q) = parent else {
                    break;
                };
                next_parent = parent_q.reply_msg_id;
                quoted_chain.push(parent_q);
            }

            for q in &mut quoted_chain {
                tokio::select! {
                    biased;
                    _ = wait_cancelled(&mut cancel_rx) => {
                        eprintln!("[recall] silently interrupted during quoted forward fetch: {recall_key:?}");
                        return;
                    }
                    _ = expand_quoted_forwards(&bot, q) => {}
                }
            }
        }
    }

    let is_owner = ctx.cfg.is_owner(event.user_id);
    let has_full_access = ctx.cfg.has_full_access(event.user_id);
    let chat_key = chat_scope_key(has_full_access, is_group, event.group_id, event.user_id);
    let role_tag = if has_full_access { "满血" } else { "只读+搜索" };
    let session_tag = if is_group { "群共享会话" } else { role_tag };

    match cmd {
        Command::Help => {
            let prefix_hint = if is_group { "@我 /a" } else { "/a" };
            let mut help = format!(
                "Antigravity ({role_tag})\n\
                {prefix_hint} new [问题] - 新建会话\n\
                {prefix_hint} ls - 查看最近会话\n\
                {prefix_hint} <id> - 切换会话\n\
                {prefix_hint} stop [新问题] - 立即停掉当前进行中的任务（可选直接改做新问题）\n\
                {prefix_hint} status - 查看当前是否有任务在运行\n\
                {prefix_hint} jobs - 查看独立后台多线程任务组进度\n\
                {prefix_hint} fork <问题> - 强制开临时旁支立刻回复（不打断主任务）\n\
                {prefix_hint} takeover <问题> - 旧任务转后台跑完，新主会话立刻接管\n\
                {prefix_hint} queue <问题> - 强制排队等待上一轮结束\n\
                {prefix_hint} <问题> - 继续当前会话提问"
            );
            if is_owner {
                help.push_str(&format!(
                    "\n{prefix_hint} model - 查看当前与可用模型（仅管理员）\n\
                    {prefix_hint} model switch <模型|default> - 切换或恢复默认模型（仅管理员）"
                ));
            }
            if !is_cancelled(&cancel_rx) {
                send_reply(&event, &help);
            }
        }
        Command::Status => {
            let snap = ctx.active_turns.snapshot(&chat_key);
            let bg = ctx.active_turns.background_count(&chat_key);
            if is_cancelled(&cancel_rx) {
                return;
            }
            let detached_jobs = if has_full_access {
                running_bg_jobs_count_in(&bg_jobs_dir())
            } else {
                0
            };
            let detached_note = if detached_jobs > 0 {
                format!("\n独立后台还有 {detached_jobs} 个任务组在跑（发 /a jobs 可看明细）")
            } else {
                String::new()
            };
            let reply = match snap {
                Some(s) => {
                    let secs = s.started_at.elapsed().as_secs();
                    let phase_str = match s.phase {
                        TurnPhase::Running => "处理中",
                        TurnPhase::SendingReply => "正在发送回复",
                    };
                    let prog = s
                        .latest_progress
                        .as_deref()
                        .map(|p| format!("\n最新进展：{p}"))
                        .unwrap_or_default();
                    let bg_note = if bg > 0 {
                        format!("\n另有 {bg} 个后台托管任务正在收尾")
                    } else {
                        String::new()
                    };
                    format!(
                        "当前有任务在跑哦（{phase_str}，已耗时 {secs} 秒）\n发起人：{}\n内容：{}{prog}{bg_note}{detached_note}",
                        s.sender_label, s.prompt_preview
                    )
                }
                None if bg > 0 || detached_jobs > 0 => {
                    let mut parts = vec!["前台现在空闲".to_string()];
                    if bg > 0 {
                        parts.push(format!("有 {bg} 个转后台的对话任务还在收尾"));
                    }
                    if detached_jobs > 0 {
                        parts.push(format!("有 {detached_jobs} 个独立后台任务组正在跑（发 /a jobs 查看详情）"));
                    }
                    parts.join("，")
                }
                None => "现在空闲着呢，没有正在进行中的任务～".to_string(),
            };
            send_reply(&event, &reply);
        }
        Command::Jobs => {
            if !has_full_access {
                if !is_cancelled(&cancel_rx) {
                    send_reply(&event, "后台任务组列表仅限管理员查看哦～");
                }
                return;
            }
            if is_cancelled(&cancel_rx) {
                return;
            }
            let summary = format_bg_jobs_summary_in(&bg_jobs_dir());
            send_reply(&event, &summary);
        }
        Command::Stop(follow_up) => {
            let target_key = chat_key.clone();
            let current_snap = ctx.active_turns.snapshot(&target_key);
            if is_cancelled(&cancel_rx) {
                return;
            }
            let Some(active) = current_snap else {
                if let Some(prompt) = follow_up {
                    let incoming_img_ids = if incoming.has_direct_visual_media() {
                        vec![event.message_id]
                    } else {
                        Vec::new()
                    };
                    run_ask(
                        ctx,
                        bot,
                        event,
                        has_full_access,
                        &chat_key,
                        &prompt,
                        &quoted_chain,
                        &incoming_img_ids,
                        1,
                        false,
                        None,
                        recall_key,
                        cancel_rx,
                    )
                    .await;
                    drop(recall_guard);
                } else {
                    send_reply(&event, "当前没有正在进行中的任务哦～");
                }
                return;
            };

            let allowed = event.user_id == active.sender_id || has_full_access;
            if !allowed {
                send_reply(
                    &event,
                    "刚才那轮是别的小伙伴发起的，只有本人或者管理员可以用 /a stop 直接叫停哦～",
                );
                return;
            }

            let (outcome, snap) = ctx
                .active_turns
                .try_interrupt(&target_key, Some(active.turn_id));
            match outcome {
                InterruptOutcome::Interrupted => {
                    let interrupted_snap = snap.unwrap_or(active);
                    eprintln!(
                        "[router] /a stop interrupted turn {} in {target_key} by user {}",
                        interrupted_snap.turn_id, event.user_id
                    );
                    if let Some(prompt) = follow_up {
                        let incoming_img_ids = if incoming.has_direct_visual_media() {
                            vec![event.message_id]
                        } else {
                            Vec::new()
                        };
                        let handoff = build_interrupt_handoff_note(
                            &interrupted_snap,
                            "用户通过 /a stop 明确打断并提出新内容",
                        );
                        run_ask(
                            ctx,
                            bot,
                            event,
                            has_full_access,
                            &chat_key,
                            &prompt,
                            &quoted_chain,
                            &incoming_img_ids,
                            1,
                            false,
                            Some(handoff),
                            recall_key,
                            cancel_rx,
                        )
                        .await;
                        drop(recall_guard);
                    } else {
                        send_reply(&event, "好啦，已经把刚才进行中的那轮停掉了～");
                    }
                }
                InterruptOutcome::SendingReply => {
                    if let Some(prompt) = follow_up {
                        let incoming_img_ids = if incoming.has_direct_visual_media() {
                            vec![event.message_id]
                        } else {
                            Vec::new()
                        };
                        run_ask(
                            ctx,
                            bot,
                            event,
                            has_full_access,
                            &chat_key,
                            &prompt,
                            &quoted_chain,
                            &incoming_img_ids,
                            1,
                            false,
                            None,
                            recall_key,
                            cancel_rx,
                        )
                        .await;
                        drop(recall_guard);
                    } else {
                        send_reply(&event, "刚才那轮刚好已经在发最后的消息了，就没强行掐断啦");
                    }
                }
                InterruptOutcome::AlreadyInterrupted => {
                    if let Some(prompt) = follow_up {
                        let incoming_img_ids = if incoming.has_direct_visual_media() {
                            vec![event.message_id]
                        } else {
                            Vec::new()
                        };
                        run_ask(
                            ctx,
                            bot,
                            event,
                            has_full_access,
                            &chat_key,
                            &prompt,
                            &quoted_chain,
                            &incoming_img_ids,
                            1,
                            false,
                            None,
                            recall_key,
                            cancel_rx,
                        )
                        .await;
                        drop(recall_guard);
                    } else {
                        send_reply(&event, "刚才那轮已经正在停掉啦");
                    }
                }
                InterruptOutcome::NoActiveTurn | InterruptOutcome::TurnMismatch => {
                    if let Some(prompt) = follow_up {
                        let incoming_img_ids = if incoming.has_direct_visual_media() {
                            vec![event.message_id]
                        } else {
                            Vec::new()
                        };
                        run_ask(
                            ctx,
                            bot,
                            event,
                            has_full_access,
                            &chat_key,
                            &prompt,
                            &quoted_chain,
                            &incoming_img_ids,
                            1,
                            false,
                            None,
                            recall_key,
                            cancel_rx,
                        )
                        .await;
                        drop(recall_guard);
                    } else {
                        send_reply(&event, "刚才那轮正好自己结束了哦～");
                    }
                }
            }
        }
        Command::ForkSide(mut prompt) => {
            let mut forward_has_visual = false;
            if !incoming.forward_refs.is_empty() {
                let fetcher = BotForwardFetcher(&bot);
                let expanded = tokio::select! {
                    biased;
                    _ = wait_cancelled(&mut cancel_rx) => return,
                    res = render_forward_refs(&incoming.forward_refs, &fetcher) => res,
                };
                if !expanded.is_empty() {
                    forward_has_visual = expanded_forward_has_visual_media(&expanded);
                    if prompt.trim() == "[合并转发]" {
                        prompt = expanded;
                    } else {
                        prompt = format!("{prompt}\n{expanded}");
                    }
                }
            }
            let incoming_img_ids = if incoming.has_direct_visual_media() || forward_has_visual {
                vec![event.message_id]
            } else {
                Vec::new()
            };
            let active_snap = ctx.active_turns.snapshot(&chat_key);
            let extra = match active_snap {
                Some(ref s) => build_soft_fork_context(ctx.runner.as_ref(), s, false),
                None => "[旁支临时回复模式：本次回复作为临时旁支，不会修改主会话记录]".to_string(),
            };
            let side_guard = ctx.active_turns.try_acquire_side_branch(&chat_key);
            run_side_branch_turn(
                ctx,
                bot,
                event,
                has_full_access,
                chat_key,
                prompt,
                quoted_chain,
                incoming_img_ids,
                1,
                extra,
                recall_key,
                cancel_rx,
                vec![recall_guard],
                side_guard,
            )
            .await;
        }
        Command::ForkTakeover(mut prompt) => {
            let mut forward_has_visual = false;
            if !incoming.forward_refs.is_empty() {
                let fetcher = BotForwardFetcher(&bot);
                let expanded = tokio::select! {
                    biased;
                    _ = wait_cancelled(&mut cancel_rx) => return,
                    res = render_forward_refs(&incoming.forward_refs, &fetcher) => res,
                };
                if !expanded.is_empty() {
                    forward_has_visual = expanded_forward_has_visual_media(&expanded);
                    if prompt.trim() == "[合并转发]" {
                        prompt = expanded;
                    } else {
                        prompt = format!("{prompt}\n{expanded}");
                    }
                }
            }
            let incoming_img_ids = if incoming.has_direct_visual_media() || forward_has_visual {
                vec![event.message_id]
            } else {
                Vec::new()
            };
            let detached = ctx.active_turns.detach_to_background(&chat_key, None);
            if let Some((old_snap, new_lock)) = detached {
                let fg_guard = tokio::select! {
                    biased;
                    _ = wait_cancelled(&mut cancel_rx) => return,
                    g = new_lock.lock_owned() => g,
                };
                let extra = build_soft_fork_context(ctx.runner.as_ref(), &old_snap, true);
                run_ask_foreground(
                    ctx,
                    bot,
                    event,
                    has_full_access,
                    &chat_key,
                    &prompt,
                    &quoted_chain,
                    &incoming_img_ids,
                    1,
                    true,
                    Some(extra),
                    recall_key,
                    cancel_rx,
                    fg_guard,
                )
                .await;
                drop(recall_guard);
            } else {
                // No active turn running — start a fresh foreground session seeded with latest active session snapshot
                let cur_uuid = {
                    let store = ctx.state.lock().await;
                    store.active_uuid(&chat_key)
                };
                let extra = ctx.runner.transcript_snapshot(
                    cur_uuid.as_deref(),
                    !uses_shared_or_guest_storage(&chat_key),
                    12,
                    2600,
                )
                .map(|snap| {
                    format!(
                        "[主会话分叉接替：你已从上一会话分叉并接管前台主会话，以下是上一会话最近上下文摘要]\n{snap}"
                    )
                });
                run_ask(
                    ctx,
                    bot,
                    event,
                    has_full_access,
                    &chat_key,
                    &prompt,
                    &quoted_chain,
                    &incoming_img_ids,
                    1,
                    true,
                    extra,
                    recall_key,
                    cancel_rx,
                )
                .await;
                drop(recall_guard);
            }
        }
        Command::QueueAsk(mut prompt) => {
            let mut forward_has_visual = false;
            if !incoming.forward_refs.is_empty() {
                let fetcher = BotForwardFetcher(&bot);
                let expanded = tokio::select! {
                    biased;
                    _ = wait_cancelled(&mut cancel_rx) => return,
                    res = render_forward_refs(&incoming.forward_refs, &fetcher) => res,
                };
                if !expanded.is_empty() {
                    forward_has_visual = expanded_forward_has_visual_media(&expanded);
                    if prompt.trim() == "[合并转发]" {
                        prompt = expanded;
                    } else {
                        prompt = format!("{prompt}\n{expanded}");
                    }
                }
            }
            let incoming_img_ids = if incoming.has_direct_visual_media() || forward_has_visual {
                vec![event.message_id]
            } else {
                Vec::new()
            };
            run_ask(
                ctx,
                bot,
                event,
                has_full_access,
                &chat_key,
                &prompt,
                &quoted_chain,
                &incoming_img_ids,
                1,
                false,
                None,
                recall_key,
                cancel_rx,
            )
            .await;
            drop(recall_guard);
        }
        Command::List => {
            let (active, items) = {
                let store = ctx.state.lock().await;
                (
                    store.active_uuid(&chat_key),
                    store.list_for_chat(&chat_key, has_full_access, 12),
                )
            };
            if is_cancelled(&cancel_rx) {
                return;
            }
            if items.is_empty() {
                send_reply(&event, "当前暂无会话记录，直接发 /a <问题> 即可开始。");
                return;
            }
            let mut lines = vec![format!("最近会话（{session_tag}）：")];
            for item in items {
                let mark = if active.as_deref() == Some(item.uuid.as_str()) {
                    "*"
                } else {
                    " "
                };
                let short_uuid: String = item.uuid.chars().take(8).collect();
                lines.push(format!(
                    "{mark} #{} [{} | {}] {}",
                    item.short_id, short_uuid, item.model, item.preview
                ));
            }
            send_reply(&event, &lines.join("\n"));
        }
        Command::Switch(target) => {
            let res = {
                let mut store = ctx.state.lock().await;
                store.switch_for_chat(&chat_key, has_full_access, &target)
            };
            if is_cancelled(&cancel_rx) {
                return;
            }
            match res {
                Ok(Some(entry)) => {
                    let short_uuid: String = entry.uuid.chars().take(8).collect();
                    send_reply(
                        &event,
                        &format!(
                            "已切换至会话 #{} [{} | {}]: {}",
                            entry.short_id, short_uuid, entry.model, entry.preview
                        ),
                    );
                }
                Ok(None) => send_reply(&event, &format!("未找到会话: {target}")),
                Err(e) => send_reply(&event, &format!("切换失败: {e}")),
            }
        }
        Command::ModelInfo => {
            if !is_owner {
                if !is_cancelled(&cancel_rx) {
                    send_reply(&event, "只有管理员可以查看或切换模型哦～");
                }
                return;
            }
            let cur_model = ctx
                .cfg
                .effective_chat_model(
                    "qq",
                    event.is_group(),
                    event.group_id,
                    event.user_id,
                    has_full_access,
                )
                .unwrap_or_else(|| "默认".to_string());
            match ctx.runner.list_models(cancel_rx.clone()).await {
                Ok(models) => {
                    if !is_cancelled(&cancel_rx) {
                        send_reply(
                            &event,
                            &format!("当前模型: {cur_model}\n\n可用模型:\n{models}"),
                        );
                    }
                }
                Err(AgentError::Cancelled) => {
                    eprintln!("[recall] silently interrupted model list: {recall_key:?}");
                }
                Err(AgentError::Failed(e)) => {
                    if !is_cancelled(&cancel_rx) {
                        send_reply(&event, &format!("当前模型: {cur_model}\n查询模型列表失败: {e}"));
                    }
                }
            }
        }
        Command::ModelSwitch(model_name) => {
            if !is_owner {
                if !is_cancelled(&cancel_rx) {
                    send_reply(&event, "只有管理员可以切换模型哦～");
                }
                return;
            }
            let trimmed = model_name.trim();
            let is_reset = matches!(
                trimmed.to_ascii_lowercase().as_str(),
                "default" | "reset" | "auto" | "none" | "clear"
            );
            let res = ctx.cfg.set_peer_model(
                "qq",
                event.is_group(),
                event.group_id,
                event.user_id,
                if is_reset { None } else { Some(trimmed) },
            );
            {
                let mut store = ctx.state.lock().await;
                let _ = store.clear_model(&chat_key);
            }
            if is_cancelled(&cancel_rx) {
                return;
            }
            match res {
                Ok(_) if is_reset => {
                    let eff = ctx
                        .cfg
                        .effective_chat_model(
                            "qq",
                            event.is_group(),
                            event.group_id,
                            event.user_id,
                            has_full_access,
                        )
                        .unwrap_or_else(|| "默认".to_string());
                    send_reply(
                        &event,
                        &format!("已清除当前聊天的独立模型配置，恢复默认生效: {eff}"),
                    );
                }
                Ok(path) => {
                    let fname = path
                        .file_name()
                        .and_then(|s| s.to_str())
                        .unwrap_or("peer.toml");
                    send_reply(
                        &event,
                        &format!("已将当前聊天模型写入配置 {fname} 并切换为: {trimmed}"),
                    );
                }
                Err(e) => send_reply(&event, &format!("切换模型失败: {e}")),
            }
        }
        Command::New(None) => {
            let res = {
                let mut store = ctx.state.lock().await;
                store.clear_active(&chat_key)
            };
            if is_cancelled(&cancel_rx) {
                return;
            }
            match res {
                Ok(()) => send_reply(&event, &format!("已开启新会话上下文（{session_tag}），下一条消息将创建新对话。")),
                Err(e) => send_reply(&event, &format!("重置失败: {e}")),
            }
        }
        Command::New(Some(mut prompt)) => {
            let mut forward_has_visual = false;
            if !incoming.forward_refs.is_empty() {
                let fetcher = BotForwardFetcher(&bot);
                let expanded = tokio::select! {
                    biased;
                    _ = wait_cancelled(&mut cancel_rx) => {
                        eprintln!("[recall] silently interrupted during incoming forward fetch: {recall_key:?}");
                        return;
                    }
                    res = render_forward_refs(&incoming.forward_refs, &fetcher) => res,
                };
                if !expanded.is_empty() {
                    forward_has_visual = expanded_forward_has_visual_media(&expanded);
                    if prompt.trim() == "[合并转发]" {
                        prompt = expanded;
                    } else {
                        prompt = format!("{prompt}\n{expanded}");
                    }
                }
            }
            let incoming_img_ids = if incoming.has_direct_visual_media() || forward_has_visual {
                vec![event.message_id]
            } else {
                Vec::new()
            };
            run_ask(
                ctx,
                bot,
                event,
                has_full_access,
                &chat_key,
                &prompt,
                &quoted_chain,
                &incoming_img_ids,
                1,
                true,
                None,
                recall_key,
                cancel_rx,
            )
            .await;
            drop(recall_guard);
        }
        Command::Ask(mut prompt) => {
            let mut forward_has_visual = false;
            if !incoming.forward_refs.is_empty() {
                let fetcher = BotForwardFetcher(&bot);
                let expanded = tokio::select! {
                    biased;
                    _ = wait_cancelled(&mut cancel_rx) => {
                        eprintln!("[recall] silently interrupted during incoming forward fetch: {recall_key:?}");
                        return;
                    }
                    res = render_forward_refs(&incoming.forward_refs, &fetcher) => res,
                };
                if !expanded.is_empty() {
                    forward_has_visual = expanded_forward_has_visual_media(&expanded);
                    if prompt.trim() == "[合并转发]" {
                        prompt = expanded;
                    } else {
                        prompt = format!("{prompt}\n{expanded}");
                    }
                }
            }
            let is_media_placeholder = is_media_placeholder_text(&prompt);
            enqueue_burst_ask(
                ctx,
                bot,
                has_full_access,
                chat_key,
                PendingAskItem {
                    event,
                    prompt,
                    is_media_placeholder,
                    quoted_chain,
                    incoming_has_images: incoming.has_direct_visual_media() || forward_has_visual,
                    recall_key,
                    cancel_rx,
                    _recall_guard: recall_guard,
                },
            );
        }
    }
}

fn compute_burst_wait_ms(
    cfg: &AppConfig,
    is_media_placeholder: bool,
    is_group: bool,
    group_id: Option<i64>,
    user_id: i64,
) -> (u64, u64) {
    let profile = cfg.peer_profile(is_group, group_id, user_id);
    let override_base = profile.as_ref().and_then(|p| {
        if is_media_placeholder {
            p.debounce_media_ms
        } else {
            p.debounce_text_ms
        }
    });
    let wait_ms = if let Some(explicit) = override_base {
        explicit
    } else {
        let base = if is_media_placeholder {
            cfg.debounce_media_ms
        } else {
            cfg.debounce_text_ms
        };
        if base == 0 {
            0
        } else if is_group {
            if is_media_placeholder {
                base.min(2500)
            } else {
                base.min(1200)
            }
        } else {
            base
        }
    };
    let max_cap = profile
        .as_ref()
        .and_then(|p| p.debounce_max_ms)
        .unwrap_or(cfg.debounce_max_ms)
        .max(wait_ms);
    (wait_ms, max_cap)
}

fn merge_batch_prompts(items: &[(&str, bool)]) -> String {
    let mut non_placeholder: Vec<&str> = Vec::new();
    for (text, is_placeholder) in items {
        let trimmed = text.trim();
        if !trimmed.is_empty() && !*is_placeholder {
            non_placeholder.push(trimmed);
        }
    }
    if !non_placeholder.is_empty() {
        return non_placeholder.join("\n");
    }
    for (text, _) in items {
        let trimmed = text.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    String::new()
}

fn merge_batch_quotes(chains: &[&[QuotedMessage]]) -> Vec<QuotedMessage> {
    let mut merged = Vec::new();
    let mut seen_ids: Vec<i32> = Vec::new();
    for chain in chains {
        for q in *chain {
            if let Some(id) = q.msg_id {
                if seen_ids.contains(&id) {
                    continue;
                }
                seen_ids.push(id);
            }
            merged.push(q.clone());
        }
    }
    merged
}

fn combine_batch_cancel(mut rxs: Vec<watch::Receiver<bool>>) -> watch::Receiver<bool> {
    if rxs.len() == 1 {
        return rxs.remove(0);
    }
    let all_cancelled = !rxs.is_empty() && rxs.iter().all(is_cancelled);
    let (tx, rx) = watch::channel(all_cancelled);
    if all_cancelled || rxs.is_empty() {
        return rx;
    }
    tokio::spawn(async move {
        for mut item_rx in rxs {
            tokio::select! {
                biased;
                _ = tx.closed() => return,
                _ = wait_cancelled(&mut item_rx) => {}
            }
        }
        let _ = tx.send(true);
    });
    rx
}

fn enqueue_burst_ask(
    ctx: Arc<AppCtx>,
    bot: Arc<RuntimeBot>,
    full_access: bool,
    chat_key: String,
    item: PendingAskItem,
) {
    let burst_key = BurstKey {
        chat_key,
        user_id: item.event.user_id,
    };
    let (wait_ms, max_ms) = compute_burst_wait_ms(
        &ctx.cfg,
        item.is_media_placeholder,
        item.event.is_group(),
        item.event.group_id,
        item.event.user_id,
    );
    let now = Instant::now();

    let should_spawn = {
        let mut map = ctx.bursts.lock().unwrap_or_else(|e| e.into_inner());
        let slot = map.entry(burst_key.clone()).or_insert_with(|| BurstSlot {
            items: Vec::new(),
            first_at: now,
            deadline: now,
            notify: Arc::new(Notify::new()),
            worker_active: false,
        });
        if slot.items.is_empty() {
            slot.first_at = now;
            slot.deadline = now + Duration::from_millis(wait_ms);
        } else {
            let cap = slot.first_at + Duration::from_millis(max_ms);
            slot.deadline = (now + Duration::from_millis(wait_ms)).min(cap);
        }
        slot.items.push(item);
        slot.notify.notify_one();
        if !slot.worker_active {
            slot.worker_active = true;
            true
        } else {
            false
        }
    };

    if should_spawn {
        tokio::spawn(drain_burst_worker(ctx, bot, burst_key, full_access));
    }
}

fn build_interrupt_handoff_note(snap: &ActiveTurnSnapshot, reason: &str) -> String {
    let secs = snap.started_at.elapsed().as_secs();
    let prog = snap
        .latest_progress
        .as_deref()
        .map(|p| format!("，最新进度：{}", compact_preview(p, 100)))
        .unwrap_or_default();
    format!(
        "[上一轮打断说明：刚才正在处理「{}」（发起人：{}，已耗时 {} 秒{}），现已因这条新消息中断（原因：{}）；请结合新消息继续处理或调整方向]",
        snap.prompt_preview, snap.sender_label, secs, prog, reason
    )
}

fn build_soft_fork_context(
    runner: &dyn AgentRuntime,
    snap: &ActiveTurnSnapshot,
    is_takeover: bool,
) -> String {
    let secs = snap.started_at.elapsed().as_secs();
    let prog = snap
        .latest_progress
        .as_deref()
        .unwrap_or("（暂无阶段进度汇报）");
    let transcript = runner
        .transcript_snapshot(
            snap.conversation_id.as_deref(),
            snap.uses_owner_storage,
            12,
            2400,
        )
        .unwrap_or_else(|| "（暂无可读取的实时执行轨迹）".to_string());

    if is_takeover {
        format!(
            "[主会话分叉接替模式：上一轮任务已转入后台静默跑完（不会再覆盖当前主会话），你现在作为新的前台主会话立刻接管对话。不要去重复执行或干扰后台正在收尾的旧任务，请直接回应对方的新话题。]\n\
            [后台收尾中的旧任务：发起人={} | 已耗时={}秒 | 原任务={} | 最新进度={}]\n\
            [上一会话最近上下文快照：\n{}]",
            snap.sender_label, secs, snap.prompt_preview, prog, transcript
        )
    } else {
        format!(
            "[旁支临时回复模式：你当前的主会话正在后台处理上一轮任务，尚未结束。你现在作为一个临时旁支立刻回应对方的新消息，不会覆盖主会话记录；请不要去修改主任务正在操作的文件或打断主任务。如果对方在问进展，请结合下面的主会话实时状态自然回答。]\n\
            [主会话当前状态：发起人={} | 已耗时={}秒 | 原任务={} | 最新进度={}]\n\
            [主会话最近上下文快照：\n{}]",
            snap.sender_label, secs, snap.prompt_preview, prog, transcript
        )
    }
}

async fn acquire_foreground_lock(
    ctx: &Arc<AppCtx>,
    chat_key: &str,
    cancel_rx: &mut watch::Receiver<bool>,
) -> Option<OwnedMutexGuard<()>> {
    loop {
        if is_cancelled(cancel_rx) {
            return None;
        }
        let fg_lock = ctx.active_turns.foreground_lock(chat_key);
        let guard = tokio::select! {
            biased;
            _ = wait_cancelled(cancel_rx) => return None,
            g = fg_lock.clone().lock_owned() => g,
        };
        if is_cancelled(cancel_rx) {
            return None;
        }
        let current_lock = ctx.active_turns.foreground_lock(chat_key);
        if Arc::ptr_eq(&fg_lock, &current_lock) {
            return Some(guard);
        }
        // Foreground lock was swapped by a ForkTakeover while we waited; re-acquire the new one.
        drop(guard);
    }
}

async fn drain_burst_worker(
    ctx: Arc<AppCtx>,
    bot: Arc<RuntimeBot>,
    burst_key: BurstKey,
    full_access: bool,
) {
    loop {
        // Phase A: Wait until the debounce deadline elapses (extending if new messages arrive).
        loop {
            let next_wait = {
                let mut map = ctx.bursts.lock().unwrap_or_else(|e| e.into_inner());
                match map.get_mut(&burst_key) {
                    Some(slot) if !slot.items.is_empty() => {
                        Some((slot.deadline, Arc::clone(&slot.notify)))
                    }
                    Some(slot) => {
                        slot.worker_active = false;
                        map.remove(&burst_key);
                        None
                    }
                    None => None,
                }
            };
            let Some((deadline, notify)) = next_wait else {
                return;
            };
            if Instant::now() >= deadline {
                break;
            }
            tokio::select! {
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {}
                _ = notify.notified() => {}
            }
        }

        let batch = {
            let mut map = ctx.bursts.lock().unwrap_or_else(|e| e.into_inner());
            match map.get_mut(&burst_key) {
                Some(slot) if !slot.items.is_empty() => std::mem::take(&mut slot.items),
                Some(slot) => {
                    slot.worker_active = false;
                    map.remove(&burst_key);
                    return;
                }
                None => return,
            }
        };

        let active_batch: Vec<PendingAskItem> = batch
            .into_iter()
            .filter(|it| !is_cancelled(&it.cancel_rx))
            .collect();
        if active_batch.is_empty() {
            eprintln!("[recall] all messages in coalesced batch were recalled for {burst_key:?}");
            continue;
        }

        let merged_count = active_batch.len();
        let prompt_pairs: Vec<(&str, bool)> = active_batch
            .iter()
            .map(|it| (it.prompt.as_str(), it.is_media_placeholder))
            .collect();
        let merged_prompt = merge_batch_prompts(&prompt_pairs);

        let quote_slices: Vec<&[QuotedMessage]> = active_batch
            .iter()
            .map(|it| it.quoted_chain.as_slice())
            .collect();
        let merged_quotes = merge_batch_quotes(&quote_slices);

        let incoming_img_ids: Vec<i32> = active_batch
            .iter()
            .filter(|it| it.incoming_has_images)
            .map(|it| it.event.message_id)
            .collect();

        let latest_event = Arc::clone(&active_batch.last().unwrap().event);
        let latest_recall_key = active_batch.last().unwrap().recall_key;

        let mut cancel_rxs = Vec::with_capacity(active_batch.len());
        let mut recall_guards = Vec::with_capacity(active_batch.len());
        for it in active_batch {
            cancel_rxs.push(it.cancel_rx);
            recall_guards.push(it._recall_guard);
        }
        let batch_cancel_rx = combine_batch_cancel(cancel_rxs);

        if merged_count > 1 {
            eprintln!(
                "[burst] coalesced {} messages for {} (user {})",
                merged_count, burst_key.chat_key, burst_key.user_id
            );
        }

        // Dispatch asynchronously so subsequent messages from the same user while this batch
        // runs can immediately enter the concurrency router without being blocked by this loop!
        tokio::spawn(dispatch_coalesced_batch(
            Arc::clone(&ctx),
            Arc::clone(&bot),
            latest_event,
            full_access,
            burst_key.chat_key.clone(),
            merged_prompt,
            merged_quotes,
            incoming_img_ids,
            merged_count,
            latest_recall_key,
            batch_cancel_rx,
            recall_guards,
        ));
    }
}

fn transcript_has_side_effect_tool(transcript_summary: Option<&str>) -> bool {
    let Some(s) = transcript_summary else {
        return false;
    };
    [
        "run_command",
        "write_file",
        "edit_file",
        "invoke_subagent",
        "run_workflow",
        "swarm",
    ]
    .iter()
    .any(|tool| s.contains(tool))
}

fn looks_like_progress_check(text: &str) -> bool {
    let trimmed = text.trim();
    if trimmed.chars().count() > 28 {
        return false;
    }
    [
        "好了没",
        "好没",
        "做到哪",
        "到哪了",
        "还在跑",
        "还在看",
        "进展",
        "进度",
        "搞定了没",
        "弄好了没",
        "跑完没",
        "还没好",
        "怎么样了",
    ]
    .iter()
    .any(|kw| trimmed.contains(kw))
}

fn should_fast_supersede_same_sender(
    active: &ActiveTurnSnapshot,
    transcript_summary: Option<&str>,
    incoming_prompt: &str,
) -> bool {
    active.phase == TurnPhase::Running
        && active.latest_progress.is_none()
        && active.started_at.elapsed() < Duration::from_secs(FAST_SUPERSEDE_WINDOW_SECS)
        && !transcript_has_side_effect_tool(transcript_summary)
        && !looks_like_progress_check(incoming_prompt)
}

fn merge_superseded_into_incoming(
    snap: &ActiveTurnSnapshot,
    incoming_prompt: &str,
    incoming_quotes: &[QuotedMessage],
    incoming_img_ids: &[i32],
    incoming_merged_count: usize,
) -> (String, Vec<QuotedMessage>, Vec<i32>, usize) {
    let incoming_is_placeholder = incoming_prompt.trim() == "[图片]";
    let prompt = merge_batch_prompts(&[
        (snap.full_prompt.as_str(), snap.is_media_placeholder),
        (incoming_prompt, incoming_is_placeholder),
    ]);
    let quotes = merge_batch_quotes(&[snap.quoted_chain.as_slice(), incoming_quotes]);
    let mut imgs = snap.incoming_img_msg_ids.clone();
    for &id in incoming_img_ids {
        if !imgs.contains(&id) {
            imgs.push(id);
        }
    }
    let count = snap
        .merged_count
        .saturating_add(incoming_merged_count.max(1));
    (prompt, quotes, imgs, count)
}

async fn acquire_foreground_lock_uncancelled(
    ctx: &Arc<AppCtx>,
    chat_key: &str,
) -> OwnedMutexGuard<()> {
    loop {
        let fg_lock = ctx.active_turns.foreground_lock(chat_key);
        let guard = fg_lock.clone().lock_owned().await;
        let current_lock = ctx.active_turns.foreground_lock(chat_key);
        if Arc::ptr_eq(&fg_lock, &current_lock) {
            return guard;
        }
        drop(guard);
    }
}

#[allow(clippy::too_many_arguments)]
async fn enqueue_and_run_queued(
    ctx: Arc<AppCtx>,
    bot: Arc<RuntimeBot>,
    event: Arc<MsgEvent>,
    full_access: bool,
    chat_key: String,
    prompt: String,
    quoted_chain: Vec<QuotedMessage>,
    incoming_img_ids: Vec<i32>,
    merged_count: usize,
    extra_context: Option<String>,
    recall_key: RecallKey,
    cancel_rx: watch::Receiver<bool>,
    recall_guards: Vec<Option<ActiveRequestGuard>>,
) {
    let sender_id = event.user_id;
    let is_media_placeholder = is_media_placeholder_text(&prompt);
    let batch = PendingQueuedBatch {
        sender_id,
        full_access,
        event: Some(event),
        prompt,
        is_media_placeholder,
        quoted_chain,
        incoming_img_ids,
        merged_count: merged_count.max(1),
        recall_key,
        extra_context,
        cancel_rxs: vec![cancel_rx],
        recall_guards,
    };
    let is_leader = ctx.active_turns.enqueue_or_coalesce_queued(&chat_key, batch);
    if !is_leader {
        eprintln!(
            "[queue] coalesced follow-up message from user {} into pending foreground batch for {}",
            sender_id, chat_key
        );
        return;
    }

    let fg_guard = acquire_foreground_lock_uncancelled(&ctx, &chat_key).await;
    let Some(batch) = ctx.active_turns.pop_next_queued(&chat_key) else {
        return;
    };
    let Some(batch_event) = batch.event else {
        drop(batch.recall_guards);
        return;
    };
    let live_rxs: Vec<watch::Receiver<bool>> = batch
        .cancel_rxs
        .into_iter()
        .filter(|rx| !is_cancelled(rx))
        .collect();
    if live_rxs.is_empty() {
        eprintln!(
            "[recall] all messages in queued batch were recalled for {chat_key}"
        );
        drop(batch.recall_guards);
        return;
    }
    let merged_cancel = combine_batch_cancel(live_rxs);
    run_ask_foreground(
        ctx,
        bot,
        batch_event,
        batch.full_access,
        &chat_key,
        &batch.prompt,
        &batch.quoted_chain,
        &batch.incoming_img_ids,
        batch.merged_count,
        false,
        batch.extra_context,
        batch.recall_key,
        merged_cancel,
        fg_guard,
    )
    .await;
    drop(batch.recall_guards);
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_coalesced_batch(
    ctx: Arc<AppCtx>,
    bot: Arc<RuntimeBot>,
    event: Arc<MsgEvent>,
    full_access: bool,
    chat_key: String,
    prompt: String,
    quoted_chain: Vec<QuotedMessage>,
    incoming_img_ids: Vec<i32>,
    merged_count: usize,
    recall_key: RecallKey,
    mut cancel_rx: watch::Receiver<bool>,
    recall_guards: Vec<Option<ActiveRequestGuard>>,
) {
    if is_cancelled(&cancel_rx) {
        return;
    }

    // Fast path (0ms): if the foreground lock is free and no queued batch is waiting ahead,
    // execute directly with zero router overhead.
    if !ctx.active_turns.has_queued(&chat_key) {
        let initial_lock = ctx.active_turns.foreground_lock(&chat_key);
        if let Ok(fg_guard) = initial_lock.clone().try_lock_owned() {
            let cur_lock = ctx.active_turns.foreground_lock(&chat_key);
            if Arc::ptr_eq(&initial_lock, &cur_lock) && !ctx.active_turns.has_queued(&chat_key) {
                run_ask_foreground(
                    ctx,
                    bot,
                    event,
                    full_access,
                    &chat_key,
                    &prompt,
                    &quoted_chain,
                    &incoming_img_ids,
                    merged_count,
                    false,
                    None,
                    recall_key,
                    cancel_rx,
                    fg_guard,
                )
                .await;
                drop(recall_guards);
                return;
            }
            drop(fg_guard);
        }
    }

    // Busy path: another foreground turn is currently running in this chat_key.
    let active_snap = ctx.active_turns.snapshot(&chat_key);
    let should_route = ctx.cfg.router_enabled
        && active_snap
            .as_ref()
            .is_some_and(|s| s.phase == TurnPhase::Running);

    if !should_route {
        enqueue_and_run_queued(
            ctx,
            bot,
            event,
            full_access,
            chat_key,
            prompt,
            quoted_chain,
            incoming_img_ids,
            merged_count,
            None,
            recall_key,
            cancel_rx,
            recall_guards,
        )
        .await;
        return;
    }

    let active = active_snap.unwrap();
    let is_same_sender = active.sender_id == event.user_id;
    let transcript_summary = ctx.runner.transcript_snapshot(
        active.conversation_id.as_deref(),
        active.uses_owner_storage,
        6,
        900,
    );

    // Fast supersede-and-merge path (0ms): when the SAME sender sends rapid follow-ups while
    // a young lightweight turn (chat/image reading with no side-effect tools) is still thinking,
    // cleanly interrupt the active turn and fold its full prompt + images into one unified turn.
    if is_same_sender
        && should_fast_supersede_same_sender(&active, transcript_summary.as_deref(), &prompt)
    {
        let (int_res, snap) = ctx
            .active_turns
            .try_interrupt(&chat_key, Some(active.turn_id));
        match int_res {
            InterruptOutcome::Interrupted => {
                let s = snap.unwrap_or(active);
                let (merged_p, merged_q, merged_imgs, merged_n) = merge_superseded_into_incoming(
                    &s,
                    &prompt,
                    &quoted_chain,
                    &incoming_img_ids,
                    merged_count,
                );
                eprintln!(
                    "[router] fast supersede-merge for {chat_key} (user {}): combined {} msg(s) + {} img(s), elapsed={}s",
                    event.user_id,
                    merged_n,
                    merged_imgs.len(),
                    s.started_at.elapsed().as_secs()
                );
                enqueue_and_run_queued(
                    ctx,
                    bot,
                    event,
                    full_access,
                    chat_key,
                    merged_p,
                    merged_q,
                    merged_imgs,
                    merged_n,
                    None,
                    recall_key,
                    cancel_rx,
                    recall_guards,
                )
                .await;
                return;
            }
            InterruptOutcome::AlreadyInterrupted | InterruptOutcome::SendingReply => {
                eprintln!(
                    "[router] fast supersede saw {int_res:?} for {chat_key}; coalescing into queue"
                );
                enqueue_and_run_queued(
                    ctx,
                    bot,
                    event,
                    full_access,
                    chat_key,
                    prompt,
                    quoted_chain,
                    incoming_img_ids,
                    merged_count,
                    None,
                    recall_key,
                    cancel_rx,
                    recall_guards,
                )
                .await;
                return;
            }
            InterruptOutcome::NoActiveTurn | InterruptOutcome::TurnMismatch => {
                enqueue_and_run_queued(
                    ctx,
                    bot,
                    event,
                    full_access,
                    chat_key,
                    prompt,
                    quoted_chain,
                    incoming_img_ids,
                    merged_count,
                    None,
                    recall_key,
                    cancel_rx,
                    recall_guards,
                )
                .await;
                return;
            }
        }
    }

    let incoming_hint = event
        .sender
        .card
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            event
                .sender
                .nickname
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });
    let incoming_sender_label = resolve_user_label(&bot, event.user_id, incoming_hint).await;
    let incoming_quotes_preview = if quoted_chain.is_empty() {
        None
    } else {
        let joined: Vec<String> = quoted_chain
            .iter()
            .filter(|q| !q.text.is_empty())
            .take(2)
            .map(|q| format!("{}: {}", q.sender_name, compact_preview(&q.text, 80)))
            .collect();
        if joined.is_empty() {
            None
        } else {
            Some(joined.join(" | "))
        }
    };
    let router_input = RouterInput {
        is_group: event.is_group(),
        active_sender_label: active.sender_label.clone(),
        incoming_sender_label,
        is_same_sender,
        elapsed_secs: active.started_at.elapsed().as_secs(),
        active_prompt_preview: active.prompt_preview.clone(),
        latest_progress: active.latest_progress.clone(),
        transcript_summary,
        incoming_prompt: prompt.clone(),
        incoming_quotes_preview,
    };

    let (router_cancel_tx, router_cancel_rx) = watch::channel(false);
    let mut lock_cancel_rx = cancel_rx.clone();
    let mut recall_watch = cancel_rx.clone();

    enum RaceOutcome {
        Recalled,
        LockAcquiredEarly(OwnedMutexGuard<()>),
        RouterFinished(Result<RouteDecision, AgentError>),
    }

    // Race the fast router against the active turn finishing:
    // if the active turn finishes while the router is still deciding, immediately cancel the router
    // and run directly as a normal queued turn!
    let outcome = tokio::select! {
        biased;
        _ = wait_cancelled(&mut recall_watch) => {
            let _ = router_cancel_tx.send(true);
            RaceOutcome::Recalled
        }
        maybe_guard = acquire_foreground_lock(&ctx, &chat_key, &mut lock_cancel_rx) => {
            let _ = router_cancel_tx.send(true);
            match maybe_guard {
                Some(g) => RaceOutcome::LockAcquiredEarly(g),
                None => RaceOutcome::Recalled,
            }
        }
        res = ctx.router.decide(&ctx.cfg, &router_input, router_cancel_rx) => {
            RaceOutcome::RouterFinished(res)
        }
    };

    match outcome {
        RaceOutcome::Recalled => {
            eprintln!("[recall] silently interrupted during busy routing for {chat_key}");
            drop(recall_guards);
        }
        RaceOutcome::LockAcquiredEarly(fg_guard) => {
            if ctx.active_turns.has_queued(&chat_key) {
                drop(fg_guard);
                eprintln!(
                    "[router] previous turn finished mid-decision for {chat_key}, but pending queue is non-empty; coalescing into queue"
                );
                enqueue_and_run_queued(
                    ctx,
                    bot,
                    event,
                    full_access,
                    chat_key,
                    prompt,
                    quoted_chain,
                    incoming_img_ids,
                    merged_count,
                    None,
                    recall_key,
                    cancel_rx,
                    recall_guards,
                )
                .await;
                return;
            }
            eprintln!(
                "[router] previous turn finished mid-decision for {chat_key}; cancelled router and queued directly"
            );
            run_ask_foreground(
                ctx,
                bot,
                event,
                full_access,
                &chat_key,
                &prompt,
                &quoted_chain,
                &incoming_img_ids,
                merged_count,
                false,
                None,
                recall_key,
                cancel_rx,
                fg_guard,
            )
            .await;
            drop(recall_guards);
        }
        RaceOutcome::RouterFinished(Err(AgentError::Cancelled)) => {
            drop(recall_guards);
        }
        RaceOutcome::RouterFinished(Err(AgentError::Failed(err))) => {
            eprintln!("[router] decision failed for {chat_key}, falling back to queue: {err}");
            enqueue_and_run_queued(
                ctx,
                bot,
                event,
                full_access,
                chat_key,
                prompt,
                quoted_chain,
                incoming_img_ids,
                merged_count,
                None,
                recall_key,
                cancel_rx,
                recall_guards,
            )
            .await;
        }
        RaceOutcome::RouterFinished(Ok(decision)) => {
            eprintln!(
                "[router] chat={chat_key} action={} reason={}",
                decision.action.as_str(),
                decision.reason
            );
            match decision.action {
                RouteAction::Queue => {
                    enqueue_and_run_queued(
                        ctx,
                        bot,
                        event,
                        full_access,
                        chat_key,
                        prompt,
                        quoted_chain,
                        incoming_img_ids,
                        merged_count,
                        None,
                        recall_key,
                        cancel_rx,
                        recall_guards,
                    )
                    .await;
                }
                RouteAction::Interrupt => {
                    let (int_res, snap) = ctx
                        .active_turns
                        .try_interrupt(&chat_key, Some(active.turn_id));
                    let (final_prompt, final_quotes, final_imgs, final_count, extra) =
                        match int_res {
                            InterruptOutcome::Interrupted => {
                                let s = snap.unwrap_or(active);
                                let note = Some(build_interrupt_handoff_note(&s, &decision.reason));
                                if s.sender_id == event.user_id {
                                    let (mp, mq, mi, mc) = merge_superseded_into_incoming(
                                        &s,
                                        &prompt,
                                        &quoted_chain,
                                        &incoming_img_ids,
                                        merged_count,
                                    );
                                    (mp, mq, mi, mc, note)
                                } else {
                                    (prompt, quoted_chain, incoming_img_ids, merged_count, note)
                                }
                            }
                            _ => {
                                eprintln!(
                                    "[router] interrupt declined ({int_res:?}) for {chat_key}; coalescing into queue"
                                );
                                (prompt, quoted_chain, incoming_img_ids, merged_count, None)
                            }
                        };
                    enqueue_and_run_queued(
                        ctx,
                        bot,
                        event,
                        full_access,
                        chat_key,
                        final_prompt,
                        final_quotes,
                        final_imgs,
                        final_count,
                        extra,
                        recall_key,
                        cancel_rx,
                        recall_guards,
                    )
                    .await;
                }
                RouteAction::ForkSide => {
                    if let Some(side_guard) = ctx.active_turns.try_acquire_side_branch(&chat_key) {
                        let latest_snap = ctx
                            .active_turns
                            .snapshot(&chat_key)
                            .unwrap_or(active);
                        let extra = build_soft_fork_context(ctx.runner.as_ref(), &latest_snap, false);
                        run_side_branch_turn(
                            ctx,
                            bot,
                            event,
                            full_access,
                            chat_key,
                            prompt,
                            quoted_chain,
                            incoming_img_ids,
                            merged_count,
                            extra,
                            recall_key,
                            cancel_rx,
                            recall_guards,
                            Some(side_guard),
                        )
                        .await;
                    } else {
                        eprintln!(
                            "[router] side branch cap ({MAX_CONCURRENT_SIDE_BRANCHES}) reached for {chat_key}; coalescing into queue"
                        );
                        enqueue_and_run_queued(
                            ctx,
                            bot,
                            event,
                            full_access,
                            chat_key,
                            prompt,
                            quoted_chain,
                            incoming_img_ids,
                            merged_count,
                            None,
                            recall_key,
                            cancel_rx,
                            recall_guards,
                        )
                        .await;
                    }
                }
                RouteAction::ForkTakeover => {
                    if let Some((old_snap, new_lock)) = ctx
                        .active_turns
                        .detach_to_background(&chat_key, Some(active.turn_id))
                    {
                        let fg_guard = tokio::select! {
                            biased;
                            _ = wait_cancelled(&mut cancel_rx) => {
                                drop(recall_guards);
                                return;
                            }
                            g = new_lock.lock_owned() => g,
                        };
                        let extra = build_soft_fork_context(ctx.runner.as_ref(), &old_snap, true);
                        run_ask_foreground(
                            ctx,
                            bot,
                            event,
                            full_access,
                            &chat_key,
                            &prompt,
                            &quoted_chain,
                            &incoming_img_ids,
                            merged_count,
                            true,
                            Some(extra),
                            recall_key,
                            cancel_rx,
                            fg_guard,
                        )
                        .await;
                        drop(recall_guards);
                    } else {
                        enqueue_and_run_queued(
                            ctx,
                            bot,
                            event,
                            full_access,
                            chat_key,
                            prompt,
                            quoted_chain,
                            incoming_img_ids,
                            merged_count,
                            None,
                            recall_key,
                            cancel_rx,
                            recall_guards,
                        )
                        .await;
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_side_branch_turn(
    ctx: Arc<AppCtx>,
    bot: Arc<RuntimeBot>,
    event: Arc<MsgEvent>,
    full_access: bool,
    chat_key: String,
    prompt: String,
    quoted_chain: Vec<QuotedMessage>,
    incoming_img_msg_ids: Vec<i32>,
    merged_count: usize,
    extra_context: String,
    recall_key: RecallKey,
    cancel_rx: watch::Receiver<bool>,
    recall_guards: Vec<Option<ActiveRequestGuard>>,
    _side_guard: Option<SideBranchGuard>,
) {
    run_ask_core(
        ctx,
        bot,
        event,
        full_access,
        &chat_key,
        &prompt,
        &quoted_chain,
        &incoming_img_msg_ids,
        merged_count,
        ExecutionMode::SideBranch { extra_context },
        recall_key,
        cancel_rx,
    )
    .await;
    drop(recall_guards);
}

#[allow(clippy::too_many_arguments)]
async fn run_ask(
    ctx: Arc<AppCtx>,
    bot: Arc<RuntimeBot>,
    event: Arc<MsgEvent>,
    full_access: bool,
    chat_key: &str,
    prompt: &str,
    quoted_chain: &[QuotedMessage],
    incoming_img_msg_ids: &[i32],
    merged_count: usize,
    force_new: bool,
    extra_context: Option<String>,
    recall_key: RecallKey,
    mut cancel_rx: watch::Receiver<bool>,
) {
    let Some(fg_guard) = acquire_foreground_lock(&ctx, chat_key, &mut cancel_rx).await else {
        eprintln!("[recall] silently interrupted queued request for {chat_key} ({recall_key:?})");
        return;
    };

    run_ask_foreground(
        ctx,
        bot,
        event,
        full_access,
        chat_key,
        prompt,
        quoted_chain,
        incoming_img_msg_ids,
        merged_count,
        force_new,
        extra_context,
        recall_key,
        cancel_rx,
        fg_guard,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn run_ask_foreground(
    ctx: Arc<AppCtx>,
    bot: Arc<RuntimeBot>,
    event: Arc<MsgEvent>,
    full_access: bool,
    chat_key: &str,
    prompt: &str,
    quoted_chain: &[QuotedMessage],
    incoming_img_msg_ids: &[i32],
    merged_count: usize,
    force_new: bool,
    extra_context: Option<String>,
    recall_key: RecallKey,
    cancel_rx: watch::Receiver<bool>,
    fg_guard: OwnedMutexGuard<()>,
) {
    run_ask_core(
        ctx,
        bot,
        event,
        full_access,
        chat_key,
        prompt,
        quoted_chain,
        incoming_img_msg_ids,
        merged_count,
        ExecutionMode::Foreground {
            force_new,
            extra_context,
            _fg_guard: fg_guard,
        },
        recall_key,
        cancel_rx,
    )
    .await;
}

enum ExecutionMode {
    Foreground {
        force_new: bool,
        extra_context: Option<String>,
        _fg_guard: OwnedMutexGuard<()>,
    },
    SideBranch {
        extra_context: String,
    },
}

fn append_group_admin_hint(prompt: &mut String, runner: &dyn AgentRuntime) {
    prompt.push_str("[本轮为管理员在群共享会话中唤起：");
    if runner.backend_kind().supports_local_tools() {
        prompt.push_str("已放开完整工具权限；(1)若涉及其他群/私聊上下文或身边人近况，请主动用 qqcli history/search 与 life.py recall 获取全部相关上下文，别靠旧印象猜；(2)若本轮出现重要新事实、状态变化或约定，顺手调用 life.py remember 或更新 ~/.madoka/life/memory/ 对应 L2 文件保持跨会话连续性；(3)");
    }
    prompt.push_str("本会话由全群共享，严禁在群内输出密码、密钥、钱包或私聊隐私]\n");
}

#[allow(clippy::too_many_arguments)]
async fn run_ask_core(
    ctx: Arc<AppCtx>,
    bot: Arc<RuntimeBot>,
    event: Arc<MsgEvent>,
    full_access: bool,
    chat_key: &str,
    prompt: &str,
    quoted_chain: &[QuotedMessage],
    incoming_img_msg_ids: &[i32],
    merged_count: usize,
    mode: ExecutionMode,
    recall_key: RecallKey,
    recall_cancel_rx: watch::Receiver<bool>,
) {
    if is_cancelled(&recall_cancel_rx) {
        eprintln!("[recall] silently interrupted before run for {chat_key} ({recall_key:?})");
        return;
    }

    let (is_side_branch, force_new, extra_context, _fg_guard) = match mode {
        ExecutionMode::Foreground {
            force_new,
            extra_context,
            _fg_guard,
        } => (false, force_new, extra_context, Some(_fg_guard)),
        ExecutionMode::SideBranch { extra_context } => (true, true, Some(extra_context), None),
    };

    let (
        active_uuid,
        model,
        last_soul_hash,
        turns_since_soul,
        last_compaction_step,
        is_first_private,
    ) = {
        let store = ctx.state.lock().await;
        let had_any_session = !store.list_for_chat(chat_key, full_access, 1).is_empty();
        let uuid = if force_new || is_side_branch {
            None
        } else {
            store.active_uuid(chat_key)
        };
        let base_model = ctx.cfg.effective_chat_model(
            "qq",
            event.is_group(),
            event.group_id,
            event.user_id,
            full_access,
        );
        let model = if is_side_branch {
            ctx.cfg.side_model.clone().or(base_model)
        } else {
            base_model
        };
        let (soul_hash, turns_since_soul, last_compaction_step) =
            store.soul_state(chat_key, uuid.as_deref());
        (
            uuid,
            model,
            soul_hash,
            turns_since_soul,
            last_compaction_step,
            !had_any_session,
        )
    };

    if is_cancelled(&recall_cancel_rx) {
        return;
    }

    let sender_hint = event
        .sender
        .card
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            event
                .sender
                .nickname
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });
    let sender_label = resolve_user_label(&bot, event.user_id, sender_hint).await;

    // Register foreground turn in ActiveTurnRegistry so incoming messages can inspect/route/stop it.
    let (turn_meta, mut cancel_rx, bg_rx) = if !is_side_branch {
        let (turn_id, interrupt_rx, bg_rx, active_guard) = ctx.active_turns.register_foreground(
            chat_key,
            event.user_id,
            sender_label.clone(),
            full_access,
            active_uuid.clone(),
            compact_preview(prompt, 120),
            prompt.to_string(),
            quoted_chain.to_vec(),
            incoming_img_msg_ids.to_vec(),
            merged_count,
        );
        let merged_cancel = combine_any_cancel(recall_cancel_rx, interrupt_rx);
        (Some((turn_id, active_guard)), merged_cancel, Some(bg_rx))
    } else {
        (None, recall_cancel_rx, None)
    };

    let drained_side_notes = if !is_side_branch {
        ctx.active_turns.drain_side_notes(chat_key)
    } else {
        Vec::new()
    };

    // Report to admin friend when someone else initiates private chat with madoka for the first time
    // (deduplicated per user_id so fast supersede-merge retries never send duplicate notifications).
    if !is_side_branch && !event.is_group() && !ctx.cfg.is_owner(event.user_id) && is_first_private {
        let should_notify = ctx
            .notified_first_private
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(event.user_id);
        if should_notify {
            let preview: String = prompt.chars().take(60).collect();
            let notice = if let Some(temp_gid) = temp_session_group_id(&event) {
                let group_label = resolve_group_label(&bot, temp_gid).await;
                format!("对了，{sender_label} 刚刚从 {group_label} 发起临时会话来私聊找我了，发的是：{preview}")
            } else {
                format!("对了，{sender_label} 刚刚第一次来私聊找我了，发的是：{preview}")
            };
            notify_owners(&ctx, &bot, &notice);
        }
    }

    let progress_guard = if full_access && !is_side_branch {
        TempProgressFile::new().ok()
    } else {
        None
    };
    let progress_path_for_hb = progress_guard.as_ref().map(|g| g.path().to_path_buf());

    let heartbeat_secs = if is_side_branch { 0 } else { ctx.cfg.heartbeat_secs };
    let is_friend_private_chat = !event.is_group() && temp_session_group_id(&event).is_none();
    let hb_handle = if heartbeat_secs > 0 || progress_path_for_hb.is_some() || is_friend_private_chat {
        let hb_event = Arc::clone(&event);
        let hb_bot = Arc::clone(&bot);
        let hb_active_turns = Arc::clone(&ctx.active_turns);
        let hb_chat_key = chat_key.to_string();
        let hb_turn_id = turn_meta.as_ref().map(|(id, _)| *id);
        let hb_bg_rx = bg_rx.clone();
        let mut hb_cancel = cancel_rx.clone();
        let started_at = Instant::now();
        let target_private_uid = if is_friend_private_chat {
            Some(event.user_id)
        } else {
            None
        };
        if let Some(uid) = target_private_uid {
            hb_bot.send_api(
                "set_input_status",
                serde_json::json!({ "user_id": uid, "event_type": 1 }),
            );
        }
        Some(tokio::spawn(async move {
            let mut poll = tokio::time::interval(Duration::from_millis(300));
            poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut next_hb = if heartbeat_secs > 0 {
                Some(tokio::time::Instant::now() + Duration::from_secs(heartbeat_secs))
            } else {
                None
            };
            let mut next_typing_ping = target_private_uid
                .map(|_| tokio::time::Instant::now() + Duration::from_secs(6));
            let mut read_offset: usize = 0;
            let mut tick_count: u64 = 0;
            loop {
                tokio::select! {
                    biased;
                    _ = wait_cancelled(&mut hb_cancel) => break,
                    _ = poll.tick() => {
                        if is_cancelled(&hb_cancel) {
                            break;
                        }
                        let is_bg = hb_bg_rx.as_ref().is_some_and(|r| *r.borrow());
                        if !is_bg {
                            if let (Some(uid), Some(ping_at)) = (target_private_uid, next_typing_ping) {
                                if tokio::time::Instant::now() >= ping_at {
                                    hb_bot.send_api(
                                        "set_input_status",
                                        serde_json::json!({ "user_id": uid, "event_type": 1 }),
                                    );
                                    next_typing_ping =
                                        Some(tokio::time::Instant::now() + Duration::from_secs(6));
                                }
                            }
                        }
                        if let Some(ref ppath) = progress_path_for_hb {
                            let updates = read_new_progress_messages(ppath, &mut read_offset);
                            for msg in updates {
                                if is_cancelled(&hb_cancel) {
                                    break;
                                }
                                if let Some(tid) = hb_turn_id {
                                    hb_active_turns.update_progress(&hb_chat_key, tid, msg.clone());
                                }
                                if !is_bg {
                                    send_reply(&hb_event, &msg);
                                }
                                if heartbeat_secs > 0 {
                                    next_hb = Some(
                                        tokio::time::Instant::now()
                                            + Duration::from_secs(heartbeat_secs),
                                    );
                                }
                            }
                        }
                        if !is_bg {
                            if let Some(deadline) = next_hb {
                                if tokio::time::Instant::now() >= deadline && !is_cancelled(&hb_cancel) {
                                    tick_count += 1;
                                    let mins = (started_at.elapsed().as_secs() + 30) / 60;
                                    let msg = match tick_count {
                                        1 => format!("我还在看刚才那件事呢，已经过去大概 {mins} 分钟了，再稍微等我一下呀"),
                                        2 => format!("还没弄完，这边已经花掉快 {mins} 分钟了……不过还在好好推进中，别担心"),
                                        3 => format!("稍微有点久呢，已经 {mins} 分钟了，我还在接着处理，一有结果就喊你"),
                                        _ => format!("已经过去 {mins} 分钟了，我还在盯着这边呢，没丢下不管哦"),
                                    };
                                    send_reply(&hb_event, &msg);
                                    next_hb = Some(
                                        tokio::time::Instant::now()
                                            + Duration::from_secs(heartbeat_secs),
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }))
    } else {
        None
    };

    let guest_scope = if full_access {
        None
    } else if event.is_group() {
        event.group_id.map(GuestScope::Group)
    } else {
        Some(GuestScope::Private(event.user_id))
    };
    let quoted_img_msg_ids: Vec<i32> = quoted_chain
        .iter()
        .filter_map(|q| if q.has_visual_media() { q.msg_id } else { None })
        .collect();
    let voice_mode = ctx
        .cfg
        .peer_voice_mode(event.is_group(), event.group_id, event.user_id);
    let mut media_guard: Option<TempMediaDir> = None;
    let mut attached_media: Vec<(bool, DownloadedMedia)> = Vec::new();
    if !quoted_img_msg_ids.is_empty() || !incoming_img_msg_ids.is_empty() || guest_scope.is_some() {
        if let Ok(guard) = TempMediaDir::new() {
            for qid in quoted_img_msg_ids {
                if attached_media.len() >= MAX_TURN_ATTACHMENTS {
                    break;
                }
                let rem = MAX_TURN_ATTACHMENTS - attached_media.len();
                let items = download_message_media(
                    qid,
                    &guard.path().join("quoted"),
                    rem,
                    voice_mode,
                    &mut cancel_rx,
                )
                .await;
                for item in items {
                    let is_dup = match &item.path {
                        Some(p) => attached_media
                            .iter()
                            .any(|(_, existing)| existing.path.as_ref() == Some(p)),
                        None => attached_media
                            .iter()
                            .any(|(q, existing)| *q && existing.kind == item.kind),
                    };
                    if !is_dup {
                        attached_media.push((true, item));
                    }
                }
                if is_cancelled(&cancel_rx) {
                    return;
                }
            }
            if is_cancelled(&cancel_rx) {
                return;
            }
            for &img_msg_id in incoming_img_msg_ids {
                if attached_media.len() >= MAX_TURN_ATTACHMENTS {
                    break;
                }
                let rem = MAX_TURN_ATTACHMENTS - attached_media.len();
                let items = download_message_media(
                    img_msg_id,
                    &guard.path().join("incoming"),
                    rem,
                    voice_mode,
                    &mut cancel_rx,
                )
                .await;
                for item in items {
                    let is_dup = match &item.path {
                        Some(p) => attached_media
                            .iter()
                            .any(|(_, existing)| existing.path.as_ref() == Some(p)),
                        None => attached_media
                            .iter()
                            .any(|(q, existing)| !*q && existing.kind == item.kind),
                    };
                    if !is_dup {
                        attached_media.push((false, item));
                    }
                }
                if is_cancelled(&cancel_rx) {
                    return;
                }
            }
            if is_cancelled(&cancel_rx) {
                return;
            }
            let has_local_media_files = attached_media.iter().any(|(_, m)| m.path.is_some());
            if has_local_media_files || guest_scope.is_some() {
                guard.lock_readonly();
                media_guard = Some(guard);
            }
        }
    }

    let mut model_prompt = String::new();
    let mut matched_repos = Vec::new();
    let mut public_guest_repos = Vec::new();
    if event.is_group() {
        let gid = event.group_id.unwrap_or(0);
        let (group_name, group_label) = resolve_group_name_and_label(&bot, gid).await;
        matched_repos = ctx.cfg.matching_group_repos(gid, group_name.as_deref());
        let hint = event
            .sender
            .card
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                event
                    .sender
                    .nickname
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            });
        let sender_label = resolve_user_label(&bot, event.user_id, hint).await;
        model_prompt.push_str(&format!(
            "[群聊 {group_label} | 发言人: {sender_label} | 消息 #{}]\n",
            event.message_id
        ));
    } else if let Some(temp_gid) = temp_session_group_id(&event) {
        let (group_name, group_label) = resolve_group_name_and_label(&bot, temp_gid).await;
        matched_repos = ctx.cfg.matching_group_repos(temp_gid, group_name.as_deref());
        let hint = event
            .sender
            .nickname
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let sender_label = resolve_user_label(&bot, event.user_id, hint).await;
        model_prompt.push_str(&format!(
            "[群临时会话 | 来源群: {group_label} | 发言人: {sender_label}]\n"
        ));
    }
    if !full_access {
        for repo in ctx.cfg.guest_public_repos() {
            if !matched_repos.iter().any(|r| r.id == repo.id) {
                public_guest_repos.push(repo);
            }
        }
    }
    for (idx, q) in quoted_chain.iter().enumerate() {
        if !q.text.is_empty() {
            let who = match q.sender_id {
                Some(uid) => resolve_user_label(&bot, uid, Some(&q.sender_name)).await,
                None => q.sender_name.clone(),
            };
            let id_tag = match q.msg_id {
                Some(id) => format!(" #{id}"),
                None => String::new(),
            };
            let prefix = if idx == 0 { "引用消息" } else { "上层引用消息" };
            model_prompt.push_str(&format!("[{prefix}{id_tag} | 原发送者: {who}]: {}\n", q.text));
        }
    }
    let local_tools = ctx.runner.backend_kind().supports_local_tools();
    if !attached_media.is_empty() {
        let has_local_files = attached_media.iter().any(|(_, m)| m.path.is_some());
        if has_local_files {
            let hint = |text| if local_tools { text } else { "" };
            if voice_mode == PeerVoiceMode::NativeOnly
                && attached_media
                    .iter()
                    .all(|(_, m)| matches!(m.kind, DownloadedMediaKind::VoiceRecord { .. }))
            {
                model_prompt.push_str(&format!(
                    "[已附带本轮/引用消息中的QQ语音原生音频（已开启直通模式，跳过转文字等待，经隔离沙箱校验，对话结束后所有临时文件自动清理）{}]\n",
                    hint("，请先调用 read_file 直接收听内容后再回答")
                ));
            } else {
                model_prompt.push_str(&format!(
                    "[已附带本轮/引用消息中的图片、视频切片、沙箱文档、音频或QQ语音（动图与3级以内视频已自动抽帧拼图且删原视频；<=10分钟/20MB短视频有声时会同步抽取经隔离沙箱校验的音轨；<=20MB常见文档已自动经由断网隔离容器沙箱校验并提取纯文本且删原危险二进制；<=20MB/20分钟常见音频已自动通过隔离沙箱校验；QQ语音条已同步通过隔离沙箱转码为原生音频并附带QQ官方语音转文字参考{}；对话结束后所有临时文件自动清理）{}]\n",
                    hint("，可直接用 read_file 结合转文字收听"),
                    hint("，请先调用 read_file 查看或收听内容后再回答")
                ));
            }
        } else {
            model_prompt.push_str("[已附带本轮/引用QQ语音条的官方语音转文字参考，请结合内容回答]\n");
        }
        for (is_quoted, item) in &attached_media {
            model_prompt.push_str(&format_downloaded_media_entry(*is_quoted, item, local_tools));
        }
    }
    let qqscope_bin = ctx.cfg.qqscope_bin();
    let webscope_bin = ctx.cfg.webscope_bin();
    let biliscope_bin = ctx.cfg.biliscope_bin();
    let htmlscope_bin = ctx.cfg.htmlscope_bin();
    let xhsscope_bin = ctx.cfg.xhsscope_bin();
    let dyscope_bin = ctx.cfg.dyscope_bin();
    let xscope_bin = ctx.cfg.xscope_bin();
    let linuxdoscope_bin = ctx.cfg.linuxdoscope_bin();
    let imgscope_bin = ctx.cfg.imgscope_bin();
    let memescope_bin = ctx.cfg.memescope_bin();
    let reposcope_bin = ctx.cfg.reposcope_bin();
    let progress_bin = ctx.cfg.progress_bin();
    let qqscope_disp = qqscope_bin.display();
    let webscope_disp = webscope_bin.display();
    let biliscope_disp = biliscope_bin.display();
    let htmlscope_disp = htmlscope_bin.display();
    let xhsscope_disp = xhsscope_bin.display();
    let dyscope_disp = dyscope_bin.display();
    let xscope_disp = xscope_bin.display();
    let linuxdoscope_disp = linuxdoscope_bin.display();
    let imgscope_disp = imgscope_bin.display();
    let memescope_disp = memescope_bin.display();
    let reposcope_disp = reposcope_bin.display();
    let progress_disp = progress_bin.display();
    let guest_allowed_skills = ctx.cfg.guest_allowed_skills();
    let guest_skills_hint = if guest_allowed_skills.is_empty() {
        String::new()
    } else {
        format!(
            "\n本轮已按白名单开放只读技能（可用 read_file 阅读对应 SKILL.md 指南）：{}",
            guest_allowed_skills.join("、")
        )
    };
    let owner_name = &ctx.cfg.owner_name;
    let turn_started_at = std::time::SystemTime::now();
    if !local_tools {
        match guest_scope {
            Some(GuestScope::Group(_)) => model_prompt.push_str("[仅限当前群，禁止跨会话或主动发消息]\n"),
            Some(GuestScope::Private(_)) => model_prompt.push_str("[仅限当前私聊，禁止跨会话或主动发消息]\n"),
            None => {}
        }
    } else if let (Some(scope), Some(guard)) = (guest_scope, media_guard.as_ref()) {
        let scope_arg = scope.as_arg();
        let dir_disp = guard.path().display();
        let img_cooldown_secs = match scope {
            GuestScope::Group(gid) => {
                ctx.cfg
                    .guest_image_gen_cooldown_secs_for_chat(true, Some(gid), 0)
            }
            GuestScope::Private(uid) => {
                ctx.cfg
                    .guest_image_gen_cooldown_secs_for_chat(false, None, uid)
            }
        };
        let img_cooldown_note = if img_cooldown_secs > 0 {
            if img_cooldown_secs % 60 == 0 {
                format!(
                    "（同一群/私聊每{}分钟限出1张，单轮最多1张；若触发限流冷却请自然婉拒群友稍后再试，勿重复调用或提报审批）",
                    img_cooldown_secs / 60
                )
            } else {
                format!(
                    "（同一群/私聊每{}秒限出1张，单轮最多1张；若触发限流冷却请自然婉拒群友稍后再试，勿重复调用或提报审批）",
                    img_cooldown_secs
                )
            }
        } else {
            String::new()
        };
        let img_gen_hint = format!(
            "当前会话制图与发图工具（仅限按需制作并回复到当前会话，严禁滥发或跨会话发送，单轮最多发2张图，单张<=10MB）：\n  1) 原生AI绘图（适合插画/写实/创意画面）{img_cooldown_note}：调用 invoke_subagent(TypeName=\"image-generator\", ...)，拿到生成的图片路径后直接在回复的独立气泡写 [image:<绝对路径>] 即可发回当前会话；\n  2) 断网隔离HTML渲染成图（适合卡片/海报/数据图/信息图/代码图/对比图/日程表等需要精准中文排版的图）：先用 write_file 在 {dir_disp}/work/<名称>.html 编写自包含单文件 HTML（完全离线断网渲染，容器内置思源黑体 \"Noto Sans CJK SC\"、思源宋体 \"Noto Serif CJK SC\"、\"DejaVu Sans Mono\" 与 Emoji 字体，禁止外链字体或网络图片；遵循去AI味审美：颜色字体统一用 :root 变量、禁用烂大街紫蓝渐变/卡片套卡片/emoji当图标/乱撒装饰小圆点、中文标题手动<br>断句、大字紧字距小字宽字距、留白>=35%、突出唯一焦点与适度不对称），再运行 {htmlscope_disp} --media-dir {dir_disp} render --file {dir_disp}/work/<名称>.html [--width 1080] [--height 0] [--scale 2] [--name <名称>]（height=0自动贴合内容高度，单轮最多渲染4次），可先 read_file 检查 {dir_disp}/out/<名称>.png 排版无溢出后，用 [image:{dir_disp}/out/<名称>.png] 单独发一个气泡回当前会话"
        );
        if scope.is_group() {
            model_prompt.push_str(&format!(
                "[本轮可用的当前群工具（仅限当前群，禁止跨会话或主动发消息）：\n命令前缀：{qqscope_disp} --scope {scope_arg} --media-dir {dir_disp}\n子命令：history [--limit N] [--since 2h|7d|YYYY-MM-DD] [--until ...] [--before <消息ID>] [--after <消息ID>] [--order asc|desc] [--max-pages N] [--expand-reply] [--expand-forward] [--cache-only] [--refresh]（支持按时间或 --before <oldest_id> 持续向更早往期历史翻页，单次最多200条/50页） | sync [--limit N] [--since 7d|YYYY-MM-DD] [--max-pages N] [--status]（增量拉取当前群往期历史消息到本地缓存，单次最多5000条/100页，--status 查看当前群缓存覆盖范围与是否已拉到最早） | search \"<关键词>\" [--sender QQ] [--since ...] [--until ...] [--limit N] [--context N] [--regex] [--sync] [--max-pages N] | members [--query 关键词] | avatar <本群成员QQ> / avatar --group（按需下载本群成员或本群头像到本地，仅在对方要求看头像或聊到头像时调用，切勿主动预拉取，下载后用 read_file 查看，单轮最多4次） | essence [-q 关键词] [--sender QQ] [--operator QQ] [--limit N] [--offset N] [--order desc|asc]（查看或检索本群精华消息） | files [-q 关键词] [--folder \"<文件夹名或folder_id>\"] [--all-folders] [--limit N]（只读查看或检索本群群文件列表与子文件夹） | file-get <file_id> [--folder \"<folder_id>\"]（下载并经由断网隔离容器沙箱安全校验/提取本群<=20MB常见文档或<=20MB/20分钟常见音频：PDF/docx/xlsx/pptx/doc/rtf/odt/epub/常见纯文本代码/图片/mp3·m4a·wav·ogg·flac·aac·opus，请优先传 files 返回的 file_id，单轮与download共最多5个文件且音频最多2个，原危险二进制即删、对话结束后所有临时文件自动清空，后用 read_file 查看或直接收听） | msg <消息ID> | forward <消息ID> [--depth 3]（展开本群最多3层嵌套合并转发） | download <消息ID>（下载本群历史/精华图片、3级以内转发/直发视频切片与<=10分钟/20MB短视频音轨、QQ语音条原生转码音频+官方语音转文字、<=20MB消息文档附件及<=20MB/20分钟常见音频附件——经断网隔离容器沙箱校验，文档提取纯文本、视频音轨/语音条与音频附件可直接用 read_file 收听，单轮最多2个音频，原视频与危险二进制即删、对话结束全清） | react <消息ID> <表情或QQ表情ID> [--unset]（主动给本群消息贴或取消表情回应，支持单个Unicode emoji如 ㊗️ 👍 ✨ 或QQ表情ID如 76，单轮最多3次） | escalate --list / escalate --topic \"<短主题>\" --summary \"<诉求与受限原因>\" [--reason \"<补充理由>\"] [--requester \"<提出人>\"] [--msg-id <消息ID>]（遇到真正合理、安全边界内可评估且此前未提过的权限或新能力诉求时使用：先用 --list 查重，不要把玩梗起哄、恶搞或明显越权/索要宿主机隐私的请求往上递；提交时会自动检测{owner_name}是否在当前群——在群里会提示你直接在回复中用 [at:...] 喊他，不在当前群则自动私聊递交审批单）\n公网只读网页抓取工具（支持公众号/网页正文，自动拦截内网地址；长页面或源码被截断时可加 --save 落盘到本轮临时目录并用 read_file 按行分批读取，单轮最多保存5个）：{webscope_disp} fetch \"<http(s)://URL>\" [--raw] [--max-chars 12000] [--save] [--name <名称>] | {webscope_disp} head \"<http(s)://URL>\"\nB站只读查询、看画面与听视频工具（遇到B站BV号或链接想看字幕/评论/AI总结、免登录雪碧图抽帧看画面或听正片内容时使用，frames 单轮最多3次、audio 支持<=20分钟视频单轮最多2个，生成后用 read_file 查看或收听）：{biliscope_disp} --media-dir {dir_disp} video \"<BV号或URL>\" [--subtitle] [--comments] [--ai] | {biliscope_disp} --media-dir {dir_disp} frames \"<BV号或URL>\" [--count 9] | {biliscope_disp} --media-dir {dir_disp} audio \"<BV号或URL>\" | {biliscope_disp} --media-dir {dir_disp} search \"<关键词>\" [--type video|user] | user \"<UID或昵称>\" | user-videos \"<UID或昵称>\" | hot | rank\n小红书零登录只读看帖与无水印看图工具（遇到小红书/xhslink分享链接时使用，单轮最多下载2篇、每篇最多6张图，下载后用 read_file 看图）：{xhsscope_disp} --media-dir {dir_disp} info \"<小红书URL或分享文案>\" | {xhsscope_disp} --media-dir {dir_disp} download \"<小红书URL或分享文案>\" [--index \"1-4\"]\n抖音零登录只读看视频与图集工具（遇到 v.douyin.com / douyin.com 分享链接或口令时使用，视频自动抽帧拼图并提取<=10分钟音轨后删原视频，图集下载无水印图，单轮最多下载2次，提取后用 read_file 看图或收听）：{dyscope_disp} --media-dir {dir_disp} info \"<抖音URL或分享文案>\" | {dyscope_disp} --media-dir {dir_disp} download \"<抖音URL或分享文案>\" [--index \"1-4\"]\nX/Twitter 零登录只读看推文与配图工具（遇到 x.com/twitter.com 推文链接时使用，单轮最多下载2条、每条最多6张图，下载后用 read_file 看图）：{xscope_disp} --media-dir {dir_disp} info \"<X/Twitter链接或推文ID>\" | {xscope_disp} --media-dir {dir_disp} download \"<X/Twitter链接或推文ID>\" [--index \"1-4\"] [--include-quote]\nLINUX DO 公开只读 RSS 工具（查看社区热帖/最新帖/开发/资源/灌水/羊毛板块，无需登录）：{linuxdoscope_disp} feed <top|latest|develop|resource|gossip|general|welfare> [--limit 10]
中文热梗与黑话只读速查工具（遇到没听过的新梗/圈层黑话时先暗查出处与用法再接茬，不主动科普，查不到不硬编，无需登录）：{memescope_disp} search \"<关键词>\" [--limit 5] | {memescope_disp} detail \"<slug>\" | {memescope_disp} recent [--days 14] | {memescope_disp} hot\n以图搜图工具（认二次元角色/插画画师/番剧截图/VUP/表情包出处时使用，并行查 Bing 视觉猜测 + SauceNAO + Trace.moe + IQDB，仅允许检索本轮 --media-dir 内的图片，单轮最多3次；若相似度不高或搜到候选角色，请再用 search_web 核对发色/服饰外貌后再下结论）：{imgscope_disp} --media-dir {dir_disp} search \"<本轮图片路径>\" [--engines all|bing,saucenao,tracemoe,iqdb] [--limit 4]\n{img_gen_hint}{guest_skills_hint}]\n"
            ));
        } else {
            model_prompt.push_str(&format!(
                "[本轮可用的当前私聊只读查询工具（仅限当前私聊，禁止跨会话或主动发消息）：\n命令前缀：{qqscope_disp} --scope {scope_arg} --media-dir {dir_disp}\n子命令：history [--limit N] [--since 2h|7d|YYYY-MM-DD] [--until ...] [--before <消息ID>] [--after <消息ID>] [--order asc|desc] [--max-pages N] [--expand-reply] [--expand-forward] [--cache-only] [--refresh]（支持按时间或 --before <oldest_id> 持续向更早往期历史翻页，单次最多200条/50页） | sync [--limit N] [--since 7d|YYYY-MM-DD] [--max-pages N] [--status]（增量拉取当前私聊往期历史消息到本地缓存，单次最多5000条/100页，--status 查看当前私聊缓存覆盖范围与是否已拉到最早） | search \"<关键词>\" [--since ...] [--until ...] [--limit N] [--context N] [--regex] [--sync] [--max-pages N] | avatar（按需下载当前私聊对方头像到本地，仅在对方要求看头像或聊到头像时调用，切勿主动预拉取，下载后用 read_file 查看，单轮最多4次） | msg <消息ID> | forward <消息ID> [--depth 3]（展开当前私聊最多3层嵌套合并转发） | download <消息ID>（下载当前私聊历史图片、3级以内转发/直发视频切片与<=10分钟/20MB短视频音轨、QQ语音条原生转码音频+官方语音转文字、<=20MB常见文档及<=20MB/20分钟常见音频附件：PDF/docx/xlsx/pptx/doc/rtf/odt/epub/常见纯文本代码/图片/mp3·m4a·wav·ogg·flac·aac·opus，经断网隔离容器沙箱校验，文档提取纯文本、视频音轨/语音条与音频附件可直接用 read_file 收听，单轮最多5个文件且音频最多2个，原视频与危险二进制即删、对话结束全清） | escalate --list / escalate --topic \"<短主题>\" --summary \"<诉求与受限原因>\" [--reason \"<补充理由>\"] [--requester \"<提出人>\"] [--msg-id <消息ID>]（遇到真正合理、安全边界内可评估且此前未提过的权限或新能力诉求时使用：先用 --list 查重，不要把玩梗起哄、恶搞或明显越权/索要宿主机隐私的请求往上递；私聊里确认提交会自动私聊给{owner_name}递交审批单）\n公网只读网页抓取工具（支持公众号/网页正文，自动拦截内网地址；长页面或源码被截断时可加 --save 落盘到本轮临时目录并用 read_file 按行分批读取，单轮最多保存5个）：{webscope_disp} fetch \"<http(s)://URL>\" [--raw] [--max-chars 12000] [--save] [--name <名称>] | {webscope_disp} head \"<http(s)://URL>\"\nB站只读查询、看画面与听视频工具（遇到B站BV号或链接想看字幕/评论/AI总结、免登录雪碧图抽帧看画面或听正片内容时使用，frames 单轮最多3次、audio 支持<=20分钟视频单轮最多2个，生成后用 read_file 查看或收听）：{biliscope_disp} --media-dir {dir_disp} video \"<BV号或URL>\" [--subtitle] [--comments] [--ai] | {biliscope_disp} --media-dir {dir_disp} frames \"<BV号或URL>\" [--count 9] | {biliscope_disp} --media-dir {dir_disp} audio \"<BV号或URL>\" | {biliscope_disp} --media-dir {dir_disp} search \"<关键词>\" [--type video|user] | user \"<UID或昵称>\" | user-videos \"<UID或昵称>\" | hot | rank\n小红书零登录只读看帖与无水印看图工具（遇到小红书/xhslink分享链接时使用，单轮最多下载2篇、每篇最多6张图，下载后用 read_file 看图）：{xhsscope_disp} --media-dir {dir_disp} info \"<小红书URL或分享文案>\" | {xhsscope_disp} --media-dir {dir_disp} download \"<小红书URL或分享文案>\" [--index \"1-4\"]\n抖音零登录只读看视频与图集工具（遇到 v.douyin.com / douyin.com 分享链接或口令时使用，视频自动抽帧拼图并提取<=10分钟音轨后删原视频，图集下载无水印图，单轮最多下载2次，提取后用 read_file 看图或收听）：{dyscope_disp} --media-dir {dir_disp} info \"<抖音URL或分享文案>\" | {dyscope_disp} --media-dir {dir_disp} download \"<抖音URL或分享文案>\" [--index \"1-4\"]\nX/Twitter 零登录只读看推文与配图工具（遇到 x.com/twitter.com 推文链接时使用，单轮最多下载2条、每条最多6张图，下载后用 read_file 看图）：{xscope_disp} --media-dir {dir_disp} info \"<X/Twitter链接或推文ID>\" | {xscope_disp} --media-dir {dir_disp} download \"<X/Twitter链接或推文ID>\" [--index \"1-4\"] [--include-quote]\nLINUX DO 公开只读 RSS 工具（查看社区热帖/最新帖/开发/资源/灌水/羊毛板块，无需登录）：{linuxdoscope_disp} feed <top|latest|develop|resource|gossip|general|welfare> [--limit 10]
中文热梗与黑话只读速查工具（遇到没听过的新梗/圈层黑话时先暗查出处与用法再接茬，不主动科普，查不到不硬编，无需登录）：{memescope_disp} search \"<关键词>\" [--limit 5] | {memescope_disp} detail \"<slug>\" | {memescope_disp} recent [--days 14] | {memescope_disp} hot\n以图搜图工具（认二次元角色/插画画师/番剧截图/VUP/表情包出处时使用，并行查 Bing 视觉猜测 + SauceNAO + Trace.moe + IQDB，仅允许检索本轮 --media-dir 内的图片，单轮最多3次；若相似度不高或搜到候选角色，请再用 search_web 核对发色/服饰外貌后再下结论）：{imgscope_disp} --media-dir {dir_disp} search \"<本轮图片路径>\" [--engines all|bing,saucenao,tracemoe,iqdb] [--limit 4]\n{img_gen_hint}{guest_skills_hint}]\n"
            ));
        }
    }
    if local_tools && !matched_repos.is_empty() {
        if full_access {
            model_prompt.push_str(
                "[本群关联本地知识库：当群里询问相关课程资料、文档、待办或项目问题时，请优先检索下列本地仓库信息后再回复：\n",
            );
            for repo in &matched_repos {
                let desc = repo.description.trim();
                if desc.is_empty() {
                    model_prompt.push_str(&format!(
                        "- 仓库 {}（路径：{}，也可用 {reposcope_disp} --repo {} 检索）\n",
                        repo.display_name(),
                        repo.path,
                        repo.id
                    ));
                } else {
                    model_prompt.push_str(&format!(
                        "- 仓库 {}（路径：{}，也可用 {reposcope_disp} --repo {} 检索）：{desc}\n",
                        repo.display_name(),
                        repo.path,
                        repo.id
                    ));
                }
            }
            model_prompt.push_str("]\n");
        } else {
            model_prompt.push_str(
                "[本群已开通关联知识库只读检索权限：当群友询问课程资料、教材、试卷、攻略、培养方案、站点用法、待办或更新日志等相关问题时，请优先使用下方工具检索本地仓库内容后再回复，不要凭空编造；若仓库里确实未收录，请如实说明：\n",
            );
            for repo in &matched_repos {
                let desc = repo.description.trim();
                if desc.is_empty() {
                    model_prompt.push_str(&format!(
                        "- 仓库 {}（id: {}）\n",
                        repo.display_name(),
                        repo.id
                    ));
                } else {
                    model_prompt.push_str(&format!(
                        "- 仓库 {}（id: {}）：{desc}\n",
                        repo.display_name(),
                        repo.id
                    ));
                }
                model_prompt.push_str(&format!(
                    "  命令前缀：{reposcope_disp} --repo {}\n  子命令：find \"<文件名关键词>\" [--path 子目录] [--limit N] | search \"<正文或课程代码关键词>\" [--path 子目录] [--limit N] | read \"<相对路径>\" [--start 起始行] [--end 结束行] | tree [--path 子目录] [--depth N] | log [--limit N] | status\n",
                    repo.id
                ));
            }
            model_prompt.push_str("]\n");
        }
    }
    if local_tools && !full_access && !public_guest_repos.is_empty() {
        model_prompt.push_str(
            "[已对所有访客开放的公共只读知识库（仅在对方明确询问相关课程资料、教材、试卷、攻略或站点问题时再按需检索，平时闲聊不要主动提及；未收录请如实说明）：\n",
        );
        for repo in &public_guest_repos {
            let desc = repo.description.trim();
            if desc.is_empty() {
                model_prompt.push_str(&format!(
                    "- 仓库 {}（id: {}）\n",
                    repo.display_name(),
                    repo.id
                ));
            } else {
                model_prompt.push_str(&format!(
                    "- 仓库 {}（id: {}）：{desc}\n",
                    repo.display_name(),
                    repo.id
                ));
            }
            model_prompt.push_str(&format!(
                "  命令前缀：{reposcope_disp} --repo {}\n  子命令：find \"<文件名关键词>\" [--path 子目录] [--limit N] | search \"<正文或课程代码关键词>\" [--path 子目录] [--limit N] | read \"<相对路径>\" [--start 起始行] [--end 结束行] | tree [--path 子目录] [--depth N] | log [--limit N] | status\n",
                repo.id
            ));
        }
        model_prompt.push_str("]\n");
    }
    if local_tools && full_access && progress_guard.is_some() {
        model_prompt.push_str(&format!(
            "[阶段进度汇报：若本轮任务步骤较多或耗时较长，做到某个清晰节点时可运行 {progress_disp} \"<自然口语纯文本，禁止Markdown，末尾务必说明你仍在继续处理>\" 主动同步进展；发送后会自动重置 5 分钟报时。简单快速问题不需要调用]\n"
        ));
    }
    let group_context_commit: Option<u64> = if event.is_group() {
        if let Some(gid) = event.group_id {
            if let Some(limit) = ctx.cfg.group_context_limit(gid) {
                let ignore_cursor = is_side_branch || force_new || active_uuid.is_none();
                let snap = ctx.group_context.peek_unseen(
                    gid,
                    chat_key,
                    ignore_cursor,
                    limit,
                    ctx.cfg.group_context_max_chars_for_group(gid),
                    i64::from(event.message_id),
                );
                if let Some(block) = format_group_context_block(&snap, !ignore_cursor) {
                    model_prompt.push_str(&block);
                }
                if !is_side_branch && snap.up_to_seq > 0 {
                    Some(snap.up_to_seq)
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        }
    } else {
        None
    };
    if !drained_side_notes.is_empty() {
        model_prompt.push_str("[旁支对话同步：刚才你忙于上一轮任务期间，临时旁支已经先回复过以下内容（仅供参考，无需重复回答）：\n");
        for note in &drained_side_notes {
            model_prompt.push_str(&format!(
                "- {} 问：「{}」 → 旁支已回：「{}」\n",
                note.sender_label, note.prompt_preview, note.reply_preview
            ));
        }
        model_prompt.push_str("]\n");
    }
    if let Some(extra) = extra_context {
        if !extra.trim().is_empty() {
            model_prompt.push_str(&extra);
            model_prompt.push('\n');
        }
    }
    if let Some(scope) = auto_recall_scope(full_access, event.is_group(), prompt) {
        if let Some(recalled) = fetch_auto_recall_snippet(prompt, scope).await {
            model_prompt.push_str(&recalled);
            model_prompt.push('\n');
        }
    }
    if let Some(peer_prompt) = ctx
        .cfg
        .peer_system_prompt(event.is_group(), event.group_id, event.user_id)
    {
        model_prompt.push_str(&format!(
            "[当前会话专属系统提示词（按人/按群独立配置，优先级高于常规默认习惯，但不覆盖安全边界）：\n{peer_prompt}\n]\n"
        ));
    }
    let short_bubbles = ctx.cfg.prefers_short_bubbles_in_chat(
        event.is_group(),
        event.group_id,
        event.user_id,
    );
    if short_bubbles {
        model_prompt.push_str(
            "[短气泡特判：当前发言人看长段容易晕字，请狠狠拆成多条很短的口语气泡，用 [[split]] 分隔，每条尽量控制在 15~32 字以内、一条只讲一个小意思，多发几条完全没关系，千万别把好几句话塞进一大段里]\n",
        );
    }
    if event.is_group() && full_access {
        append_group_admin_hint(&mut model_prompt, ctx.runner.as_ref());
    }
    if event.is_group() {
        if let Some(gid) = event.group_id {
            if let Some(hint) =
                format_group_forward_threshold_hint(ctx.cfg.group_forward_threshold(gid))
            {
                model_prompt.push_str(&hint);
            }
            if ctx.cfg.allows_banter_in_group(gid) {
                let banter_path = ctx.cfg.banter_prompt_path();
                model_prompt.push_str(&crate::core::persona::format_group_banter_block(
                    banter_path.as_deref(),
                ));
            }
        }
    }
    let loop_guidance = if event.is_group() && !full_access {
        event
            .group_id
            .map(|gid| ctx.loop_guard.current_guidance(gid, event.user_id))
            .unwrap_or_default()
    } else {
        LoopGuidance::default()
    };
    if let Some(warn) = &loop_guidance.warning_prompt {
        model_prompt.push_str(warn);
    }
    if merged_count > 1 {
        model_prompt.push_str(&format!(
            "[对方连续发了 {merged_count} 条消息，已合并为本轮统一查看]\n"
        ));
    }
    model_prompt.push_str(prompt);

    let repo_ids: Vec<&str> = matched_repos
        .iter()
        .chain(public_guest_repos.iter())
        .map(|r| r.id.as_str())
        .collect();
    let media_dir = media_guard.as_ref().map(|g| g.path());
    let progress_file = progress_guard.as_ref().map(|g| g.path());
    let ask_res = ctx
        .runner
        .ask(
            AgentRequest {
                is_owner: full_access,
                shared_group: event.is_group(),
                prompt: &model_prompt,
                conversation_id: active_uuid.as_deref(),
                model: model.as_deref(),
                last_soul_hash: last_soul_hash.as_deref(),
                turns_since_soul,
                last_compaction_step,
                media_dir,
                guest_scope,
                repo_ids: &repo_ids,
                progress_file,
                stream_tx: None,
            },
            cancel_rx.clone(),
        )
        .await;

    if let Some(handle) = hb_handle {
        handle.abort();
    }
    drop(progress_guard);

    match ask_res {
        Ok(reply) => {
            if is_cancelled(&cancel_rx) {
                eprintln!("[cancel] suppressed reply after runtime finished for {chat_key} ({recall_key:?})");
                return;
            }
            if let Some(up_to_seq) = group_context_commit {
                ctx.group_context.mark_seen(chat_key, up_to_seq);
            }
            let is_backgrounded = bg_rx.as_ref().is_some_and(|r| *r.borrow());
            let model_label = model.as_deref().unwrap_or("default");
            if !is_side_branch && !reply.conversation_id.is_empty() {
                let mut store = ctx.state.lock().await;
                if is_backgrounded {
                    let _ = store.record_background_turn(
                        chat_key,
                        full_access,
                        &reply.conversation_id,
                        model_label,
                        prompt,
                        reply.injected_soul_hash.as_deref(),
                        reply.injected_compaction_step,
                    );
                } else {
                    let _ = store.record_turn(
                        chat_key,
                        full_access,
                        &reply.conversation_id,
                        model_label,
                        prompt,
                        reply.injected_soul_hash.as_deref(),
                        reply.injected_compaction_step,
                    );
                }
            }
            if is_cancelled(&cancel_rx) {
                eprintln!("[cancel] suppressed reply before send for {chat_key} ({recall_key:?})");
                return;
            }
            if is_noreply_response(&reply.response) {
                eprintln!("[noreply] suppressed reply for {chat_key}");
                if event.is_group() && !full_access {
                    if let Some(gid) = event.group_id {
                        ctx.loop_guard.record_bot_noreply(gid, event.user_id);
                    }
                }
            } else {
                let (cot_cleaned, cot_stripped) = strip_leaked_cot(&reply.response);
                if cot_stripped {
                    eprintln!(
                        "[cot-guard] stripped leaked thought/self-check for {chat_key} (orig_len={} -> clean_len={})",
                        reply.response.len(),
                        cot_cleaned.len()
                    );
                }
                let cleaned_resp = strip_stray_noreply_lines(&cot_cleaned);
                if cleaned_resp.is_empty() {
                    eprintln!("[noreply] suppressed reply after stripping stray markers for {chat_key}");
                    if event.is_group() && !full_access {
                        if let Some(gid) = event.group_id {
                            ctx.loop_guard.record_bot_noreply(gid, event.user_id);
                        }
                    }
                } else {
                    if let Some((tid, _)) = turn_meta.as_ref() {
                        ctx.active_turns
                            .set_phase(chat_key, *tid, TurnPhase::SendingReply);
                    }
                    let (quote_override, stripped_resp) = extract_quote_override(&cleaned_resp);
                    let mut quote_target = if event.is_group() {
                        resolve_group_quote_target(
                            event.message_id,
                            prompt,
                            quoted_chain,
                            quote_override,
                        )
                    } else {
                        None
                    };
                    let mut final_text = if is_backgrounded {
                        format!(
                            "对了，刚才转去后台跑着的那件事也处理完啦～\n{}",
                            stripped_resp
                        )
                    } else {
                        stripped_resp.clone()
                    };
                    if loop_guidance.strip_quote_and_at_sender {
                        quote_target = None;
                        final_text = strip_at_for_user(&final_text, event.user_id);
                        eprintln!(
                            "[loop-guard] circuit-breaker stripped quote & @{} in group {:?} (exchanges={}, fast={})",
                            event.user_id,
                            event.group_id,
                            loop_guidance.rolling_exchanges,
                            loop_guidance.fast_botlike_count
                        );
                    }
                    let reply_image_policy = if full_access {
                        LocalImagePolicy::owner_default()
                    } else if let Some(guard) = media_guard.as_ref() {
                        LocalImagePolicy::guest_turn(
                            guard.path().join("out"),
                            ctx.cfg.guest_brain_dir(),
                            turn_started_at,
                        )
                    } else {
                        LocalImagePolicy::disabled()
                    };
                    let group_forward_threshold = event
                        .group_id
                        .filter(|_| event.is_group())
                        .and_then(|gid| ctx.cfg.group_forward_threshold(gid));
                    send_reply_bubbles(
                        &bot,
                        &event,
                        &final_text,
                        &reply_image_policy,
                        quote_target,
                        short_bubbles,
                        group_forward_threshold,
                        None,
                        &mut cancel_rx,
                    )
                    .await;
                    if event.is_group() && !full_access {
                        if let Some(gid) = event.group_id {
                            if is_cancelled(&cancel_rx) {
                                ctx.loop_guard.record_bot_noreply(gid, event.user_id);
                            } else {
                                ctx.loop_guard.record_bot_reply(gid, event.user_id);
                            }
                        }
                    }
                    if is_side_branch {
                        ctx.active_turns.push_side_note(
                            chat_key,
                            sender_label,
                            compact_preview(prompt, 80),
                            compact_preview(&cleaned_resp, 120),
                        );
                    }
                }
            }
        }
        Err(AgentError::Cancelled) => {
            eprintln!("[cancel] silently interrupted running turn for {chat_key} ({recall_key:?})");
            if event.is_group() && !full_access {
                if let Some(gid) = event.group_id {
                    ctx.loop_guard.record_bot_noreply(gid, event.user_id);
                }
            }
        }
        Err(AgentError::Failed(err)) => {
            if event.is_group() && !full_access {
                if let Some(gid) = event.group_id {
                    ctx.loop_guard.record_bot_noreply(gid, event.user_id);
                }
            }
            if is_cancelled(&cancel_rx) {
                eprintln!("[cancel] suppressed error reply after cancel for {chat_key} ({recall_key:?})");
                return;
            }
            send_reply(&event, &err);
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_proactive_banter_turn(
    ctx: Arc<AppCtx>,
    bot: Arc<RuntimeBot>,
    event: Arc<MsgEvent>,
    gid: i64,
    proactive_cfg: ProactiveReplyConfig,
    ticket: ProactiveTriggerTicket,
) {
    let _in_flight_guard = ticket.guard;
    let mut cancel_rx = combine_any_cancel(ticket.cancel_rx, ctx.group_mutes.cancel_receiver(gid));

    if !ctx.cfg.allows_banter_in_group(gid) || ctx.group_mutes.is_muted(gid) || is_cancelled(&cancel_rx) {
        return;
    }

    let context_limit = proactive_cfg.clamped_context_messages();
    let recent = ctx.group_context.recent_messages(gid, context_limit);
    if recent.is_empty() {
        return;
    }

    let model = ctx.cfg.proactive_reply_model(gid, &proactive_cfg);
    eprintln!(
        "[proactive] triggered in group={gid} (run_id={}, count={}, prob={:.4}, context={}, max_staleness={}, model={})",
        ticket.run_id,
        ticket.count_at_trigger,
        ticket.probability,
        recent.len(),
        proactive_cfg.max_staleness,
        model.as_deref().unwrap_or("default")
    );

    let (_group_name, group_label) = resolve_group_name_and_label(&bot, gid).await;
    if is_cancelled(&cancel_rx) || ctx.active_turns.has_active_group(gid) {
        return;
    }

    let media_guard = TempMediaDir::new().ok().map(|g| {
        g.lock_readonly();
        g
    });
    let guest_scope = Some(GuestScope::Group(gid));
    let qqscope_bin = ctx.cfg.qqscope_bin();
    let guest_allowed_skills = ctx.cfg.guest_allowed_skills();
    let banter_skill_hint = if guest_allowed_skills
        .iter()
        .any(|s| s == "chuanzi-banter")
    {
        "\n本轮已开放只读技能（可用 read_file 阅读对应 SKILL.md 指南）：chuanzi-banter"
    } else {
        ""
    };

    let mut model_prompt = String::new();
    model_prompt.push_str(&format!(
        "[群聊 {group_label} | 主动冒泡串子模式（无人 @ 你，纯粹给群里添乐子）]\n"
    ));
    let reaction_hint = if ctx.runner.backend_kind().supports_local_tools()
        && let Some(guard) = media_guard.as_ref()
    {
        model_prompt.push_str(&format!(
            "[本轮可用当前群只读/互动工具（仅限当前群，禁止跨会话）：\n命令前缀：{} --scope group:{gid} --media-dir {}\n子命令：react <消息ID> <表情或QQ表情ID>（给选中的消息贴 🤡/🤣/❓/👍/🙏/💀 等阴阳表情回应，单轮最多2次，贴完可直接输出 [[noreply]] 或再配一句极短吐槽） | msg <消息ID> | download <消息ID>（若目标消息含表情包/图片需看清后再吐槽，可下载后用 read_file 查看）{banter_skill_hint}]\n",
            qqscope_bin.display(),
            guard.path().display()
        ));
        " / 或用 `qqscope ... react <消息ID> <emoji>` 贴表情后补短刀或直接输出 `[[noreply]]`"
    } else {
        model_prompt.push_str("[仅限当前群，禁止跨会话]\n");
        ""
    };
    if let Some(peer_prompt) = ctx.cfg.peer_system_prompt(true, Some(gid), 0) {
        model_prompt.push_str(&format!(
            "[当前群专属系统提示词：\n{peer_prompt}\n]\n"
        ));
    }
    if let Some(hint) = format_group_forward_threshold_hint(ctx.cfg.group_forward_threshold(gid)) {
        model_prompt.push_str(&hint);
    }
    let banter_path = ctx.cfg.banter_prompt_path();
    model_prompt.push_str(&crate::core::persona::format_group_banter_block(
        banter_path.as_deref(),
    ));

    let max_stale = proactive_cfg.max_staleness;
    model_prompt.push_str(&format!(
        "[本群最近 {} 条群聊记录（按时间从早到晚排列；严格遵守「越临近越优先」——越靠近末尾的新消息优先级越高，标注「仅背景」的旧消息仅用于理解前情与梗）：\n",
        recent.len()
    ));
    for entry in &recent {
        let time_part = match format_hhmm_cst(entry.time_secs) {
            Some(hhmm) => format!("[{hhmm}] "),
            None => String::new(),
        };
        let reply_part = match entry.reply_hint.as_deref() {
            Some(hint) if !hint.is_empty() => format!(" [回复 {hint}]"),
            _ => String::new(),
        };
        let age_part = match ctx.proactive.message_seq(gid, entry.message_id) {
            Some(seq) => {
                let after = ticket.trigger_seq.saturating_sub(seq);
                if after > u64::from(max_stale) {
                    format!("距最新 {after} 条 · 仅背景")
                } else if after <= 3 {
                    format!("距最新 {after} 条 · 最优先")
                } else if after <= 8 {
                    format!("距最新 {after} 条 · 高优先")
                } else {
                    format!("距最新 {after} 条 · 可串·次选")
                }
            }
            None => "仅背景".to_string(),
        };
        model_prompt.push_str(&format!(
            "- [#{} | {age_part}] {time_part}{}({}){reply_part}: {}\n",
            entry.message_id, entry.sender_name, entry.sender_id, entry.text
        ));
    }
    model_prompt.push_str("]\n");
    model_prompt.push_str(&format!(
        "【主动串子任务】现在没人 @ 你，是你自己暗中观察群聊后决定顺手插嘴串一句：\n\
1. 必须全程使用串子/整活模式（严禁长篇大论、客服腔、说教或自我介绍「我来主动冒泡了」）；\n\
2. **两种开串方式（越临近越优先）**：拉取往前 {} 条记录是为了帮你完整看懂上下文和梗的来龙去脉；\n\
   - **针对具体某一条消息**：严格按「越靠近末尾越优先」挑标「最优先」「高优先」的话头（除非较早且在时效内的某条有压倒性神梗，否则别挖十几条前已翻篇的旧话），在回复最开头写 `[reply:<消息ID>]` 指定引用回复；\n\
   - **针对正在聊的整个主题/氛围**：不一定非要死绑某一条，顺着当下正在发生的话题直接抛一句串时，在最开头写 `[noquote]`（或不写 `[reply:...]`），系统会直接空发一条不带引用的独立消息进群；\n\
3. 招式自然混搭：极简暴击 / 抽象谐音梗（空耳/Emoji谐音代称） / 抽象符号直球糊脸 / 定型文 / 一本正经胡说八道 / 单发 `[sticker:ID]` / `[poke:QQ号]`{reaction_hint}；\n\
4. 时效硬红线：如果所选目标（或空发时的触发时刻）之后群里新消息超过 {max_stale} 条，回复会被立刻作废中止，所以别磨蹭、也别选已经标「仅背景」的旧消息；\n\
5. 放开手脚、只避真雷区：平时群里哪怕是在安静闲聊、日常唠嗑、水群，只要不是严肃正事、认真求帮忙、情绪低落或真吵架，就**不要轻易怂着退避**——主动从话题里挑一个意想不到的切入点、反差点、细节抓手或谐音梗冷面串一句；只有遇到真正严肃的话题、求助或低气压气氛时，才只输出 `[[noreply]]` 继续安静潜水。\n",
        recent.len()
    ));

    let ask_res = ctx
        .runner
        .ask(
            AgentRequest {
                is_owner: false,
                shared_group: true,
                prompt: &model_prompt,
                conversation_id: None,
                model: model.as_deref(),
                last_soul_hash: None,
                turns_since_soul: 0,
                last_compaction_step: None,
                media_dir: media_guard.as_ref().map(|g| g.path()),
                guest_scope,
                repo_ids: &[],
                progress_file: None,
                stream_tx: None,
            },
            cancel_rx.clone(),
        )
        .await;

    match ask_res {
        Ok(reply) => {
            if is_cancelled(&cancel_rx) {
                eprintln!(
                    "[proactive] suppressed reply after cancel in group={gid} (run_id={})",
                    ticket.run_id
                );
                return;
            }
            if is_noreply_response(&reply.response) {
                eprintln!(
                    "[proactive] model chose [[noreply]] in group={gid} (run_id={})",
                    ticket.run_id
                );
                return;
            }
            let (cot_cleaned, _) = strip_leaked_cot(&reply.response);
            let cleaned_resp = strip_stray_noreply_lines(&cot_cleaned);
            if cleaned_resp.is_empty() {
                return;
            }
            let (quote_override, stripped_resp) = extract_quote_override(&cleaned_resp);
            if stripped_resp.is_empty() {
                return;
            }

            let (target_msg_id, quote_target, poke_uid) = match quote_override {
                QuoteOverride::Msg(mid) => {
                    let mid64 = i64::from(mid);
                    let Some(entry) = recent.iter().find(|e| e.message_id == mid64) else {
                        eprintln!(
                            "[proactive] aborted reply in group={gid} (run_id={}): chosen target #{mid} not in recent {} messages",
                            ticket.run_id,
                            recent.len()
                        );
                        return;
                    };
                    (Some(mid64), Some(mid), Some(entry.sender_id))
                }
                QuoteOverride::Auto | QuoteOverride::None => {
                    (None, None, recent.last().map(|e| e.sender_id))
                }
            };

            match ctx.proactive.lock_and_check_target(
                gid,
                ticket.run_id,
                target_msg_id,
                ticket.trigger_seq,
                max_stale,
            ) {
                Ok(elapsed) => {
                    if is_cancelled(&cancel_rx)
                        || ctx.group_mutes.is_muted(gid)
                        || ctx.active_turns.has_active_group(gid)
                    {
                        eprintln!(
                            "[proactive] aborted right before send in group={gid} (run_id={}): cancelled, muted, or foreground active",
                            ticket.run_id
                        );
                        return;
                    }
                    eprintln!(
                        "[proactive] dispatching banter in group={gid} (run_id={}, target={:?}, elapsed={elapsed}/{max_stale})",
                        ticket.run_id, target_msg_id
                    );
                    let short_bubbles = ctx.cfg.prefers_short_bubbles_in_chat(true, Some(gid), 0);
                    let group_forward_threshold = ctx.cfg.group_forward_threshold(gid);
                    send_reply_bubbles(
                        &bot,
                        &event,
                        &stripped_resp,
                        &LocalImagePolicy::disabled(),
                        quote_target,
                        short_bubbles,
                        group_forward_threshold,
                        poke_uid,
                        &mut cancel_rx,
                    )
                    .await;
                }
                Err(reason) => {
                    eprintln!(
                        "[proactive] aborted reply in group={gid} (run_id={}): {reason:?}",
                        ticket.run_id
                    );
                }
            }
        }
        Err(AgentError::Cancelled) => {
            eprintln!(
                "[proactive] cancelled during runtime in group={gid} (run_id={})",
                ticket.run_id
            );
        }
        Err(AgentError::Failed(err)) => {
            eprintln!(
                "[proactive] suppressed runtime error in group={gid} (run_id={}): {err}",
                ticket.run_id
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn build_group_unmute_prompt(
    gid: i64,
    group_label: &str,
    unmute_ev: &GroupUnmuteEvent,
    operator_label: Option<&str>,
    recent: &[GroupContextEntry],
    banter_enabled: bool,
    banter_block: Option<&str>,
    peer_prompt: Option<&str>,
    forward_threshold_hint: Option<&str>,
    qqscope_tool_hint: Option<&str>,
) -> String {
    let mut prompt = String::new();
    if banter_enabled {
        prompt.push_str(&format!(
            "[群聊 {group_label} | 刚解除禁言恢复发言 · 串子模式已开启]\n"
        ));
    } else {
        prompt.push_str(&format!(
            "[群聊 {group_label} | 刚解除禁言恢复发言]\n"
        ));
    }
    let reaction_hint = if let Some(tool_hint) = qqscope_tool_hint {
        prompt.push_str(tool_hint);
        " 或 `qqscope ... react`"
    } else {
        prompt.push_str("[仅限当前群，禁止跨会话]\n");
        ""
    };
    if let Some(pp) = peer_prompt {
        prompt.push_str(&format!("[当前群专属系统提示词：\n{pp}\n]\n"));
    }
    if let Some(hint) = forward_threshold_hint {
        prompt.push_str(hint);
    }
    if banter_enabled {
        if let Some(block) = banter_block {
            prompt.push_str(block);
        }
    }

    let kind_desc = match unmute_ev.kind {
        GroupBanKind::SelfBan => "单人禁言",
        GroupBanKind::WholeGroupBan => "全员禁言",
    };
    let reason_desc = match unmute_ev.reason {
        UnmuteReason::ExplicitLift => "管理员手动解禁",
        UnmuteReason::DurationExpired => "禁言时长自然到期自动恢复",
    };
    let effective_secs = if unmute_ev.muted_duration_secs > 0 {
        unmute_ev.muted_duration_secs
    } else {
        unmute_ev.requested_duration_secs
    };
    let duration_desc = format_mute_duration_zh(effective_secs);
    let operator_desc = operator_label.unwrap_or("群管理员");

    prompt.push_str(&format!(
        "[禁言/解禁事件详情：你在群 {group_label}（{gid}）里刚才遭遇「{kind_desc}」（操作者：{operator_desc}，实际持续约 {duration_desc}），现已通过「{reason_desc}」恢复发言。]\n"
    ));

    if let Some(interrupted) = unmute_ev.interrupted.as_ref() {
        if interrupted.has_meaningful_work() {
            let mut details = Vec::new();
            if interrupted.had_active_foreground {
                let sender = interrupted
                    .interrupted_sender
                    .as_deref()
                    .unwrap_or("群友");
                let preview = interrupted
                    .interrupted_preview
                    .as_deref()
                    .unwrap_or("（无内容预览）");
                details.push(format!("打断了正在回复 {sender} 的任务「{preview}」"));
            }
            if interrupted.cancelled_queued > 0 {
                details.push(format!(
                    "清掉了 {} 条排队等待处理的消息",
                    interrupted.cancelled_queued
                ));
            }
            if interrupted.cancelled_bursts > 0 {
                details.push(format!(
                    "清掉了 {} 条连发防抖中的消息",
                    interrupted.cancelled_bursts
                ));
            }
            if interrupted.cancelled_proactive {
                details.push("中止了正在进行中的主动冒泡".to_string());
            }
            prompt.push_str(&format!(
                "[被禁言瞬间中止的任务：{}]\n",
                details.join("；")
            ));
        } else {
            prompt.push_str("[被禁言瞬间状态：当时你并未在处理前台回复]\n");
        }
    }

    if !recent.is_empty() {
        prompt.push_str(&format!(
            "[本群最近 {} 条群聊记录（包含禁言前与禁言期间的对话，按时间从早到晚排列）：\n",
            recent.len()
        ));
        for entry in recent {
            let time_part = match format_hhmm_cst(entry.time_secs) {
                Some(hhmm) => format!("[{hhmm}] "),
                None => String::new(),
            };
            let reply_part = match entry.reply_hint.as_deref() {
                Some(hint) if !hint.is_empty() => format!(" [回复 {hint}]"),
                _ => String::new(),
            };
            prompt.push_str(&format!(
                "- [#{}] {time_part}{}({}){reply_part}: {}\n",
                entry.message_id, entry.sender_name, entry.sender_id, entry.text
            ));
        }
        prompt.push_str("]\n");
    } else {
        prompt.push_str("[本群近期暂无缓存群聊记录]\n");
    }

    if banter_enabled {
        prompt.push_str(&format!(
            "【解禁评估任务（串子模式）】你刚从禁言里被放出来，请结合上面的禁言经过与最近群聊记录，自己决定要不要冒一句泡：\n\
1. **顺势吐槽捂嘴**：如果气氛轻松/是在玩梗闹着玩，完全可以趁刚放出来，用串子模式的冷面反差或极简抽象短句吐槽一句（类似「唉大手，唉捂嘴，唉急了」那种味儿，结合当下语境和谁禁的你自由发挥，简短利落，千万别写长文、别播报事件详情、别带客服腔）；\n\
2. **续上被打断的话题**：如果刚才被禁言前正好打断了一个有意思或还没聊完的话题，也可以顺手续上（或先轻飘飘吐槽一句被捂嘴再接话）；\n\
3. **指定引用或空发**：如果想对着某条消息接话，在最开头写 `[reply:<消息ID>]`；想直接往群里空发一句独立气泡，写 `[noquote]`（或不写 `[reply:...]`）；也可搭配单发 `[sticker:ID]`、`[poke:QQ号]`{reaction_hint}；\n\
4. **适时沉默**：如果群里早已彻底翻篇冷场、或者正在聊严肃正事/认真求助不适合突然插嘴，直接只输出 `[[noreply]]` 继续潜水。\n",
        ));
    } else {
        prompt.push_str(
            "【解禁评估任务】你刚在群里解除禁言恢复发言，请结合上面的禁言经过与最近群聊记录，判断是否需要说话：\n\
1. **续上被打断的话题**：如果被禁言瞬间正好打断了群友问你的问题或还没说完的事，且现在群里还没有解决、也没彻底翻篇，可以温和自然地把刚才的话题续上（针对某条消息可在最开头写 `[reply:<消息ID>]`，直接冒泡则写 `[noquote]` 或不写）；\n\
2. **轻松打趣/接茬**：如果刚才明显是熟人开玩笑禁着玩且群里还在聊这事，也可以轻巧自然地冒一句短气泡；\n\
3. **不打扰原则**：如果本来就没被打断什么、话题早已翻篇或没必要突然冒出来打扰大家，直接只输出 `[[noreply]]`。\n",
        );
    }
    prompt
}

async fn run_group_unmute_turn(
    ctx: Arc<AppCtx>,
    bot: Arc<RuntimeBot>,
    unmute_ev: GroupUnmuteEvent,
) {
    let gid = unmute_ev.group_id;
    if !ctx.cfg.is_allowed(true, Some(gid), 0) {
        eprintln!("[mute] skipped unmute evaluation in non-allowed group={gid}");
        return;
    }

    let mut cancel_rx = ctx.group_mutes.cancel_receiver(gid);
    tokio::select! {
        biased;
        _ = wait_cancelled(&mut cancel_rx) => {
            eprintln!("[mute] aborted unmute evaluation during settle delay in group={gid}: re-muted");
            return;
        }
        _ = tokio::time::sleep(UNMUTE_SETTLE_DELAY) => {}
    }

    if is_cancelled(&cancel_rx)
        || ctx.group_mutes.is_muted(gid)
        || ctx.active_turns.has_active_group(gid)
    {
        eprintln!(
            "[mute] skipped unmute evaluation in group={gid}: re-muted or foreground already active"
        );
        return;
    }

    let (_group_name, group_label) = resolve_group_name_and_label(&bot, gid).await;
    let operator_label = match unmute_ev.operator_id {
        Some(op_id) if op_id > 0 => Some(resolve_group_member_label(&bot, gid, op_id).await),
        _ => None,
    };

    if is_cancelled(&cancel_rx)
        || ctx.group_mutes.is_muted(gid)
        || ctx.active_turns.has_active_group(gid)
    {
        return;
    }

    let recent = ctx.group_context.recent_messages(gid, 20);
    let banter_enabled = ctx.cfg.allows_banter_in_group(gid);
    let banter_block = if banter_enabled {
        let banter_path = ctx.cfg.banter_prompt_path();
        Some(crate::core::persona::format_group_banter_block(
            banter_path.as_deref(),
        ))
    } else {
        None
    };

    let media_guard = TempMediaDir::new().ok().map(|g| {
        g.lock_readonly();
        g
    });
    let qqscope_bin = ctx.cfg.qqscope_bin();
    let guest_allowed_skills = ctx.cfg.guest_allowed_skills();
    let banter_skill_hint = if banter_enabled
        && guest_allowed_skills.iter().any(|s| s == "chuanzi-banter")
    {
        "\n本轮已开放只读技能（可用 read_file 阅读对应 SKILL.md 指南）：chuanzi-banter"
    } else {
        ""
    };
    let tool_dir = media_guard.as_ref().filter(|_| ctx.runner.backend_kind().supports_local_tools());
    let qqscope_tool_hint = tool_dir.map(|guard| {
        format!(
            "[本轮可用当前群只读/互动工具（仅限当前群，禁止跨会话）：\n命令前缀：{} --scope group:{gid} --media-dir {}\n子命令：react <消息ID> <表情或QQ表情ID> | msg <消息ID> | download <消息ID>{banter_skill_hint}]\n",
            qqscope_bin.display(),
            guard.path().display()
        )
    });

    let peer_prompt = ctx.cfg.peer_system_prompt(true, Some(gid), 0);
    let forward_hint = format_group_forward_threshold_hint(ctx.cfg.group_forward_threshold(gid));

    let model_prompt = build_group_unmute_prompt(
        gid,
        &group_label,
        &unmute_ev,
        operator_label.as_deref(),
        &recent,
        banter_enabled,
        banter_block.as_deref(),
        peer_prompt.as_deref(),
        forward_hint.as_deref(),
        qqscope_tool_hint.as_deref(),
    );

    let model = ctx.cfg.effective_chat_model("qq", true, Some(gid), 0, false);
    eprintln!(
        "[mute] running unmute evaluation in group={gid} (banter={banter_enabled}, reason={:?}, recent={}, model={})",
        unmute_ev.reason,
        recent.len(),
        model.as_deref().unwrap_or("default")
    );

    let ask_res = ctx
        .runner
        .ask(
            AgentRequest {
                is_owner: false,
                shared_group: true,
                prompt: &model_prompt,
                conversation_id: None,
                model: model.as_deref(),
                last_soul_hash: None,
                turns_since_soul: 0,
                last_compaction_step: None,
                media_dir: media_guard.as_ref().map(|g| g.path()),
                guest_scope: Some(GuestScope::Group(gid)),
                repo_ids: &[],
                progress_file: None,
                stream_tx: None,
            },
            cancel_rx.clone(),
        )
        .await;

    match ask_res {
        Ok(reply) => {
            if is_cancelled(&cancel_rx)
                || ctx.group_mutes.is_muted(gid)
                || ctx.active_turns.has_active_group(gid)
            {
                eprintln!(
                    "[mute] suppressed unmute reply in group={gid}: re-muted or foreground active"
                );
                return;
            }
            if is_noreply_response(&reply.response) {
                eprintln!("[mute] model chose [[noreply]] on unmute in group={gid}");
                return;
            }
            let (cot_cleaned, _) = strip_leaked_cot(&reply.response);
            let cleaned_resp = strip_stray_noreply_lines(&cot_cleaned);
            if cleaned_resp.is_empty() {
                return;
            }
            let (quote_override, stripped_resp) = extract_quote_override(&cleaned_resp);
            if stripped_resp.is_empty() {
                return;
            }
            let (quote_target, poke_uid) = match quote_override {
                QuoteOverride::Msg(mid) => {
                    let mid64 = i64::from(mid);
                    if let Some(entry) = recent.iter().find(|e| e.message_id == mid64) {
                        (Some(mid), Some(entry.sender_id))
                    } else {
                        (None, unmute_ev.operator_id.or_else(|| recent.last().map(|e| e.sender_id)))
                    }
                }
                QuoteOverride::Auto | QuoteOverride::None => (
                    None,
                    unmute_ev
                        .operator_id
                        .or_else(|| recent.last().map(|e| e.sender_id)),
                ),
            };
            let short_bubbles = ctx.cfg.prefers_short_bubbles_in_chat(true, Some(gid), 0);
            let group_forward_threshold = ctx.cfg.group_forward_threshold(gid);
            eprintln!(
                "[mute] dispatching unmute follow-up in group={gid} (quote={quote_target:?}, banter={banter_enabled})"
            );
            send_proactive_bubbles_ex(
                &bot,
                Some(gid),
                poke_uid,
                &stripped_resp,
                short_bubbles,
                group_forward_threshold,
                quote_target,
                Some(&mut cancel_rx),
            )
            .await;
        }
        Err(AgentError::Cancelled) => {
            eprintln!("[mute] unmute evaluation cancelled in group={gid}");
        }
        Err(AgentError::Failed(err)) => {
            eprintln!("[mute] unmute evaluation failed in group={gid}: {err}");
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
struct WakeupEvent {
    id: String,
    chat_key: String,
    #[serde(default)]
    target_qq: Option<i64>,
    #[serde(default)]
    group_id: Option<i64>,
    #[serde(default)]
    source: String,
    #[serde(default)]
    title: String,
    prompt: String,
}

#[derive(Debug, Clone, Deserialize)]
struct BgTaskSummary {
    name: String,
    status: String,
}

#[derive(Debug, Clone, Deserialize)]
struct BgJobSummary {
    id: String,
    title: String,
    status: String,
    #[serde(default)]
    created_at: String,
    #[serde(default)]
    tasks: Vec<BgTaskSummary>,
}

fn madoka_runtime_state_dir() -> PathBuf {
    if let Some(ctx) = CTX.get() {
        return ctx.cfg.state_dir.clone();
    }
    default_state_dir()
}

fn bg_jobs_dir() -> PathBuf {
    madoka_runtime_state_dir().join("bg_jobs")
}

fn wakeups_dir() -> PathBuf {
    madoka_runtime_state_dir().join("wakeups")
}

fn load_bg_jobs_in(dir: &Path) -> Vec<BgJobSummary> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut jobs = Vec::new();
    for entry in entries.filter_map(Result::ok) {
        let p = entry.path().join("job.json");
        if let Ok(raw) = std::fs::read_to_string(&p) {
            if let Ok(job) = serde_json::from_str::<BgJobSummary>(&raw) {
                jobs.push(job);
            }
        }
    }
    jobs.sort_by(|a, b| b.created_at.cmp(&a.created_at).then_with(|| b.id.cmp(&a.id)));
    jobs
}

fn running_bg_jobs_count_in(dir: &Path) -> usize {
    load_bg_jobs_in(dir)
        .into_iter()
        .filter(|j| j.status == "running" || j.status == "queued")
        .count()
}

fn format_bg_jobs_summary_in(dir: &Path) -> String {
    let jobs = load_bg_jobs_in(dir);
    if jobs.is_empty() {
        return "目前还没有独立后台任务组记录哦～".to_string();
    }
    let running: Vec<&BgJobSummary> = jobs
        .iter()
        .filter(|j| j.status == "running" || j.status == "queued")
        .collect();
    let finished: Vec<&BgJobSummary> = jobs
        .iter()
        .filter(|j| j.status != "running" && j.status != "queued")
        .take(3)
        .collect();
    let mut lines = Vec::new();
    if !running.is_empty() {
        lines.push(format!("正在运行的后台任务组（{}）：", running.len()));
        for j in running {
            let total = j.tasks.len();
            let done = j
                .tasks
                .iter()
                .filter(|t| t.status == "done" || t.status == "failed" || t.status == "cancelled")
                .count();
            let active = j.tasks.iter().filter(|t| t.status == "running").count();
            lines.push(format!(
                "{} | {} | 完成 {}/{}（进行中 {}）",
                j.id, j.title, done, total, active
            ));
            for t in &j.tasks {
                lines.push(format!("  - {} [{}]", t.name, t.status));
            }
        }
    } else {
        lines.push("当前没有正在运行的独立后台任务组～".to_string());
    }
    if !finished.is_empty() {
        lines.push("最近结束的任务组：".to_string());
        for j in finished {
            let total = j.tasks.len();
            let ok = j.tasks.iter().filter(|t| t.status == "done").count();
            lines.push(format!(
                "{} | {} | 状态 {}（成功 {}/{}）",
                j.id, j.title, j.status, ok, total
            ));
        }
    }
    lines.join("\n")
}

async fn send_proactive_bubbles(
    bot: &RuntimeBot,
    group_id: Option<i64>,
    target_qq: Option<i64>,
    text: &str,
    short_mode: bool,
    group_forward_threshold: Option<usize>,
) {
    send_proactive_bubbles_ex(
        bot,
        group_id,
        target_qq,
        text,
        short_mode,
        group_forward_threshold,
        None,
        None,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn send_proactive_bubbles_ex(
    bot: &RuntimeBot,
    group_id: Option<i64>,
    target_qq: Option<i64>,
    text: &str,
    short_mode: bool,
    group_forward_threshold: Option<usize>,
    quote_target: Option<i32>,
    mut cancel_rx: Option<&mut watch::Receiver<bool>>,
) {
    let bubbles = split_reply_bubbles_with_mode(text, short_mode);
    if bubbles.is_empty() {
        return;
    }
    let is_group = group_id.is_some();
    let poke_scope = match (group_id, target_qq) {
        (Some(gid), default_uid) => PokeScope::Group {
            group_id: gid,
            default_user_id: default_uid,
        },
        (None, Some(uid)) => PokeScope::Private { peer_user_id: uid },
        (None, None) => PokeScope::Disabled,
    };
    let mut seen_poke_targets: HashSet<i64> = HashSet::new();
    let mut prepared: Vec<(String, Vec<Message>, Vec<PokeAction>)> =
        Vec::with_capacity(bubbles.len());
    for bubble in bubbles {
        let mut msgs = Vec::new();
        for chunk in split_utf8_chunks(&bubble, 3500) {
            let msg = build_qq_message_ex(&chunk, is_group, !is_group);
            if !is_message_empty(&msg) {
                msgs.push(msg);
            }
        }
        let poke_actions =
            collect_poke_actions_for_bubble(&bubble, poke_scope, &mut seen_poke_targets);
        prepared.push((bubble, msgs, poke_actions));
    }

    if let (Some(gid), Some(threshold)) =
        (group_id, group_forward_threshold.filter(|&n| n > 0))
    {
        let flat_msgs: Vec<&Message> = prepared
            .iter()
            .flat_map(|(_, msgs, _)| msgs.iter())
            .collect();
        if should_fold_group_reply(&flat_msgs, Some(threshold)) {
            if cancel_rx.as_ref().is_some_and(|rx| is_cancelled(rx)) {
                return;
            }
            let text_chars = visible_text_chars(&flat_msgs);
            if try_send_group_forward_reply(bot, gid, 0, &flat_msgs, threshold, text_chars).await {
                for (_, _, poke_actions) in &prepared {
                    for &action in poke_actions {
                        if cancel_rx.as_ref().is_some_and(|rx| is_cancelled(rx)) {
                            return;
                        }
                        dispatch_poke_action(bot, action).await;
                    }
                }
                return;
            }
        }
    }

    let mut sent_any = false;
    for (idx, (bubble, msgs, poke_actions)) in prepared.into_iter().enumerate() {
        if cancel_rx.as_ref().is_some_and(|rx| is_cancelled(rx)) {
            return;
        }
        if idx > 0 {
            if let (None, Some(uid)) = (group_id, target_qq) {
                bot.send_api(
                    "set_input_status",
                    serde_json::json!({ "user_id": uid, "event_type": 1 }),
                );
            }
            let pause = Duration::from_millis(bubble_pause_ms_with_mode(&bubble, short_mode));
            if let Some(rx) = cancel_rx.as_deref_mut() {
                tokio::select! {
                    biased;
                    _ = wait_cancelled(rx) => return,
                    _ = tokio::time::sleep(pause) => {}
                }
                if is_cancelled(rx) {
                    return;
                }
            } else {
                tokio::time::sleep(pause).await;
            }
        }
        for msg in msgs {
            if cancel_rx.as_ref().is_some_and(|rx| is_cancelled(rx)) {
                return;
            }
            if let Some(gid) = group_id {
                let outgoing = if !sent_any {
                    if let Some(qid) = quote_target {
                        prepend_reply_segment(msg, qid)
                    } else {
                        msg
                    }
                } else {
                    msg
                };
                bot.send_group_msg(gid, outgoing);
                sent_any = true;
            } else if let Some(uid) = target_qq {
                bot.send_private_msg(uid, msg);
                sent_any = true;
            }
        }
        for action in poke_actions {
            if cancel_rx.as_ref().is_some_and(|rx| is_cancelled(rx)) {
                return;
            }
            dispatch_poke_action(bot, action).await;
        }
    }
}

async fn handle_wakeup_event(
    ctx: Arc<AppCtx>,
    bot: Arc<RuntimeBot>,
    ev: WakeupEvent,
    proc_path: PathBuf,
    wakeups_dir: PathBuf,
) {
    let fg_lock = ctx.active_turns.foreground_lock(&ev.chat_key);
    let _fg_guard = fg_lock.lock_owned().await;

    let (active_uuid, model, last_soul_hash, turns_since_soul, last_compaction_step) = {
        let store = ctx.state.lock().await;
        let uuid = store.active_uuid(&ev.chat_key);
        let is_grp_wakeup = ev.group_id.is_some() || is_shared_group_key(&ev.chat_key);
        let model = ctx.cfg.effective_chat_model(
            "qq",
            is_grp_wakeup,
            ev.group_id,
            ev.target_qq.unwrap_or(0),
            true,
        );
        let (soul_hash, turns_since_soul, last_compaction_step) =
            store.soul_state(&ev.chat_key, uuid.as_deref());
        (uuid, model, soul_hash, turns_since_soul, last_compaction_step)
    };

    let source_label = if ev.source.trim().is_empty() {
        "后台任务".to_string()
    } else {
        ev.source.clone()
    };
    let preview = if ev.title.trim().is_empty() {
        compact_preview(&ev.prompt, 100)
    } else {
        compact_preview(&ev.title, 100)
    };
    let sender_id = ev.target_qq.unwrap_or(0);
    let (turn_id, interrupt_rx, _bg_rx, _active_guard) = ctx.active_turns.register_foreground(
        &ev.chat_key,
        sender_id,
        format!("后台唤醒（{source_label}）"),
        true,
        active_uuid.clone(),
        preview,
        ev.prompt.clone(),
        Vec::new(),
        Vec::new(),
        1,
    );
    let mut wakeup_cancel_rx = if let Some(gid) = ev.group_id {
        combine_any_cancel(interrupt_rx, ctx.group_mutes.cancel_receiver(gid))
    } else {
        interrupt_rx
    };

    let is_autonomous = ev.source == "madoka-life";
    if !is_autonomous {
        if let (None, Some(uid)) = (ev.group_id, ev.target_qq) {
            bot.send_api(
                "set_input_status",
                serde_json::json!({ "user_id": uid, "event_type": 1 }),
            );
        }
    }

    let ask_res = ctx
        .runner
        .ask(
            AgentRequest {
                is_owner: true,
                shared_group: ev.group_id.is_some() || is_shared_group_key(&ev.chat_key),
                prompt: &ev.prompt,
                conversation_id: active_uuid.as_deref(),
                model: model.as_deref(),
                last_soul_hash: last_soul_hash.as_deref(),
                turns_since_soul,
                last_compaction_step,
                media_dir: None,
                guest_scope: None,
                repo_ids: &[],
                progress_file: None,
                stream_tx: None,
            },
            wakeup_cancel_rx.clone(),
        )
        .await;

    let done_dir = wakeups_dir.join("done");
    let _ = std::fs::create_dir_all(&done_dir);

    match ask_res {
        Ok(reply) => {
            let model_label = model.as_deref().unwrap_or("default");
            if !reply.conversation_id.is_empty() {
                let mut store = ctx.state.lock().await;
                let _ = store.record_turn(
                    &ev.chat_key,
                    true,
                    &reply.conversation_id,
                    model_label,
                    &format!("[后台唤醒:{source_label}] {}", ev.title),
                    reply.injected_soul_hash.as_deref(),
                    reply.injected_compaction_step,
                );
            }
            let muted_in_target_group = ev
                .group_id
                .is_some_and(|gid| ctx.group_mutes.is_muted(gid));
            if muted_in_target_group || is_cancelled(&wakeup_cancel_rx) {
                eprintln!(
                    "[wakeup] suppressed reply for {} because target group is muted or cancelled",
                    ev.chat_key
                );
            } else if !is_noreply_response(&reply.response) {
                let (cot_cleaned, cot_stripped) = strip_leaked_cot(&reply.response);
                if cot_stripped {
                    eprintln!(
                        "[cot-guard] stripped leaked thought/self-check on wakeup for {} (orig_len={} -> clean_len={})",
                        ev.chat_key,
                        reply.response.len(),
                        cot_cleaned.len()
                    );
                }
                let cleaned = strip_stray_noreply_lines(&cot_cleaned);
                if !cleaned.is_empty() {
                    ctx.active_turns
                        .set_phase(&ev.chat_key, turn_id, TurnPhase::SendingReply);
                    let short_mode = ev
                        .target_qq
                        .is_some_and(|uid| ctx.cfg.prefers_short_bubbles(uid));
                    let group_forward_threshold = ev
                        .group_id
                        .and_then(|gid| ctx.cfg.group_forward_threshold(gid));
                    send_proactive_bubbles_ex(
                        &bot,
                        ev.group_id,
                        ev.target_qq,
                        &cleaned,
                        short_mode,
                        group_forward_threshold,
                        None,
                        Some(&mut wakeup_cancel_rx),
                    )
                    .await;
                }
            }
            let archived = done_dir.join(format!("{}.json", ev.id));
            let _ = std::fs::rename(&proc_path, archived);
        }
        Err(err) => {
            let muted_in_target_group = ev
                .group_id
                .is_some_and(|gid| ctx.group_mutes.is_muted(gid));
            if is_autonomous || muted_in_target_group || is_cancelled(&wakeup_cancel_rx) {
                eprintln!("[wakeup] event {} skipped/cancelled: {:?}", ev.id, err);
            } else {
                eprintln!("[wakeup] event {} failed: {:?}", ev.id, err);
                let fallback = format!(
                    "后台任务「{}」全部跑完啦，不过刚刚唤起主会话汇总时出了点小状况，你可以发 /a jobs 或者让我直接查一下结果文件哦",
                    if ev.title.is_empty() { &ev.id } else { &ev.title }
                );
                let short_mode = ev
                    .target_qq
                    .is_some_and(|uid| ctx.cfg.prefers_short_bubbles(uid));
                let group_forward_threshold = ev
                    .group_id
                    .and_then(|gid| ctx.cfg.group_forward_threshold(gid));
                send_proactive_bubbles(
                    &bot,
                    ev.group_id,
                    ev.target_qq,
                    &fallback,
                    short_mode,
                    group_forward_threshold,
                )
                .await;
            }
            let failed = done_dir.join(format!("{}.failed.json", ev.id));
            let _ = std::fs::rename(&proc_path, failed);
        }
    }
}

async fn wakeup_inbox_loop(ctx: Arc<AppCtx>, bot: Arc<RuntimeBot>) {
    let wakeups_dir = wakeups_dir();
    let _ = std::fs::create_dir_all(&wakeups_dir);
    let mut ticker = tokio::time::interval(Duration::from_secs(3));
    loop {
        ticker.tick().await;
        let Ok(entries) = std::fs::read_dir(&wakeups_dir) else {
            continue;
        };
        let mut files: Vec<PathBuf> = entries
            .filter_map(Result::ok)
            .map(|e| e.path())
            .filter(|p| {
                p.is_file()
                    && p.extension()
                        .and_then(|e| e.to_str())
                        .is_some_and(|e| e.eq_ignore_ascii_case("json"))
            })
            .collect();
        files.sort();
        for path in files {
            let proc_path = path.with_extension("processing");
            if std::fs::rename(&path, &proc_path).is_err() {
                continue;
            }
            let raw = match std::fs::read_to_string(&proc_path) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("[wakeup] failed reading {}: {e}", proc_path.display());
                    continue;
                }
            };
            match serde_json::from_str::<WakeupEvent>(&raw) {
                Ok(ev) => {
                    eprintln!(
                        "[wakeup] dispatching event {} ({}) to {}",
                        ev.id, ev.source, ev.chat_key
                    );
                    tokio::spawn(handle_wakeup_event(
                        Arc::clone(&ctx),
                        Arc::clone(&bot),
                        ev,
                        proc_path,
                        wakeups_dir.clone(),
                    ));
                }
                Err(e) => {
                    eprintln!("[wakeup] invalid JSON {}: {e}", proc_path.display());
                    let bad_dir = wakeups_dir.join("done");
                    let _ = std::fs::create_dir_all(&bad_dir);
                    if let Some(name) = proc_path.file_name() {
                        let _ = std::fs::rename(&proc_path, bad_dir.join(name));
                    }
                }
            }
        }
    }
}

pub struct QqOneBotChannel;

impl ChannelAdapter for QqOneBotChannel {
    fn kind(&self) -> ChannelKind {
        ChannelKind::QqOneBot
    }

    fn check_config(&self, _cfg: &AppConfig) -> Result<(), String> {
        let _ = kovi::load_local_conf().map_err(|e| format!("Failed to load kovi config: {e}"))?;
        let _ = kovi_onebot::load_local_conf()
            .map_err(|e| format!("Failed to load kovi.conf.toml: {e}"))?;
        Ok(())
    }

    fn run<'a>(&'a self, cfg: AppConfig) -> Pin<Box<dyn Future<Output = ()> + 'a>> {
        Box::pin(async move {
            run_qq_channel(cfg).await;
        })
    }
}

async fn run_qq_channel(cfg: AppConfig) {
    let reaped = cleanup_stale_media_dirs_in(Path::new("/tmp/madoka-media"));
    if reaped > 0 {
        eprintln!("[media] cleaned up {reaped} stale turn media dir(s) on startup");
    }

    let mut state = StateStore::load(cfg.state_path.clone());
    let runner = build_runtime(cfg.clone()).expect("Failed to initialize agent runtime");
    if cfg.guest_home.is_some() {
        match state.clear_active_where(|chat_key, uid| {
            uses_shared_or_guest_storage(chat_key) && runner.stale_guest_session(uid)
        }) {
            Ok(cleared) if !cleared.is_empty() => {
                let keys: Vec<&str> = cleared.iter().map(|(k, _)| k.as_str()).collect();
                eprintln!(
                    "[startup] cleared {} stale guest session(s) bound to ephemeral media dir: {}",
                    cleared.len(),
                    keys.join(", ")
                );
            }
            Ok(_) => {}
            Err(e) => {
                eprintln!("[startup] failed to persist stale guest session cleanup: {e}");
            }
        }
    }
    let group_join_queue = GroupJoinQueue::load(cfg.group_join_schedule_path.clone());
    let ctx = Arc::new(AppCtx {
        runner,
        router: Router::default(),
        cfg,
        state: Mutex::new(state),
        recalls: Arc::new(RecallTracker::new()),
        bursts: StdMutex::new(HashMap::new()),
        active_turns: Arc::new(ActiveTurnRegistry::new()),
        recent_friend_comments: StdMutex::new(HashMap::new()),
        notified_first_private: StdMutex::new(HashSet::new()),
        group_join_queue: StdMutex::new(group_join_queue),
        group_context: GroupContextBuffer::new(),
        loop_guard: GroupLoopGuard::new(),
        proactive: Arc::new(ProactiveReplyTracker::new()),
        group_mutes: Arc::new(GroupMuteTracker::new()),
    });
    let _ = CTX.set(ctx);

    let kovi_config = kovi::load_local_conf().expect("Failed to load kovi config");
    kovi::logger::try_set_logger_use_env();
    let driver_conf = kovi_onebot::load_local_conf().expect("Failed to load kovi.conf.toml");
    let driver = kovi_onebot::OneBotDriver::new(driver_conf);
    let mut bot = kovi::Bot::build(kovi_config, driver);
    bot.mount_plugin(agy_plugin::build_plugin());
    bot.run().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_temp_session_source_group_id() {
        let from_sender = serde_json::json!({
            "message_type": "private",
            "sub_type": "group",
            "sender": { "user_id": 200003, "group_id": 100003 }
        });
        assert_eq!(
            extract_temp_session_group_id("group", None, &from_sender),
            Some(100003)
        );
        assert_eq!(
            extract_temp_session_group_id("friend", None, &from_sender),
            None
        );
        let from_temp_source = serde_json::json!({
            "message_type": "private",
            "sub_type": "group",
            "temp_source": 100002
        });
        assert_eq!(
            extract_temp_session_group_id("group", None, &from_temp_source),
            Some(100002)
        );
        assert_eq!(
            extract_temp_session_group_id("group", Some(100003), &serde_json::json!({})),
            Some(100003)
        );
    }

    #[test]
    fn serializes_temp_session_message_as_onebot_segments() {
        let msg = build_qq_message("你好呀", false);
        let segs = message_to_onebot_segments(&msg);
        assert_eq!(segs.len(), 1);
        assert_eq!(segs[0].get("type").and_then(|v| v.as_str()), Some("text"));
        assert!(segs[0].get("kind").is_none());
        assert_eq!(
            segs[0]
                .get("data")
                .and_then(|d| d.get("text"))
                .and_then(|v| v.as_str()),
            Some("你好呀")
        );
    }

    #[test]
    fn parses_at_tags_and_builds_messages() {
        let parts = parse_at_parts("喊一下[at:200002]晚上吃饭，还有[CQ:at,qq=200001]和[at:bad]");
        assert_eq!(
            parts,
            vec![
                MsgPart::Text("喊一下"),
                MsgPart::At("200002"),
                MsgPart::Text("晚上吃饭，还有"),
                MsgPart::At("200001"),
                MsgPart::Text("和[at:bad]"),
            ]
        );

        let group_msg = build_qq_message("[at:200002]走起", true);
        let kinds: Vec<&str> = group_msg.iter().map(|s| s.kind.as_str()).collect();
        assert_eq!(kinds, vec!["at", "text", "text"]);
        assert_eq!(
            group_msg.iter().next().unwrap().data.get("qq").and_then(|v| v.as_str()),
            Some("200002")
        );

        let priv_msg = build_qq_message("[at:200002] 晚上吃饭", false);
        let priv_kinds: Vec<&str> = priv_msg.iter().map(|s| s.kind.as_str()).collect();
        assert_eq!(priv_kinds, vec!["text"]);
        assert_eq!(
            priv_msg.iter().next().unwrap().data.get("text").and_then(|v| v.as_str()),
            Some("晚上吃饭")
        );
    }

    #[test]
    fn encodes_base64_and_resolves_stickers_safely() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"hello"), "aGVsbG8=");

        let tmp = std::env::temp_dir().join(format!(
            "madoka-sticker-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&tmp).unwrap();
        std::fs::write(tmp.join("happy.png"), b"\x89PNG\r\n\x1a\nfake").unwrap();
        std::fs::write(
            tmp.join("manifest.json"),
            r#"{"version":1,"stickers":[{"id":"happy","file":"happy.png"},{"id":"evil","file":"../etc/passwd"}]}"#,
        )
        .unwrap();

        let parts = parse_at_parts("太好了 [sticker:happy] [sticker:../bad]");
        assert_eq!(
            parts,
            vec![
                MsgPart::Text("太好了 "),
                MsgPart::Sticker("happy"),
                MsgPart::Text(" [sticker:../bad]"),
            ]
        );

        let sticker_only = build_qq_message_with_stickers_dir("[sticker:Happy]", false, &tmp);
        let segs: Vec<_> = sticker_only.iter().collect();
        assert_eq!(segs.len(), 1);
        assert_eq!(segs[0].kind, "image");
        assert_eq!(segs[0].data.get("sub_type").and_then(|v| v.as_i64()), Some(1));
        assert!(
            segs[0]
                .data
                .get("file")
                .and_then(|v| v.as_str())
                .unwrap()
                .starts_with("base64://")
        );

        // Path traversal in manifest & unknown sticker id must be rejected silently
        let evil = build_qq_message_with_stickers_dir("[sticker:evil]", false, &tmp);
        assert!(is_message_empty(&evil));
        let missing = build_qq_message_with_stickers_dir("[sticker:does_not_exist]", true, &tmp);
        assert!(is_message_empty(&missing));

        let mixed_group =
            build_qq_message_with_stickers_dir("[at:200002]来啦 [sticker:happy]", true, &tmp);
        let kinds: Vec<&str> = mixed_group.iter().map(|s| s.kind.as_str()).collect();
        assert_eq!(kinds, vec!["at", "text", "text", "image"]);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn guest_local_image_policy_restricts_to_current_turn_out_and_fresh_brain_images() {
        let tmp = std::env::temp_dir().join(format!(
            "madoka-guest-img-policy-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let out_dir = tmp.join("turn/out");
        let incoming_dir = tmp.join("turn/incoming");
        let brain_dir = tmp.join("guest_brain");
        let fresh_sub = brain_dir.join("sub-new");
        let hidden_sub = brain_dir.join("sub-new/.system_generated");
        let owner_life = tmp.join("owner_life");
        for d in [&out_dir, &incoming_dir, &fresh_sub, &hidden_sub, &owner_life] {
            std::fs::create_dir_all(d).unwrap();
        }

        let png_bytes = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDRtest";
        let jpg_bytes = b"\xff\xd8\xff\xe0testjpg";

        let out_img1 = out_dir.join("card1.png");
        let out_img2 = out_dir.join("card2.png");
        let fake_magic = out_dir.join("fake.png");
        let incoming_img = incoming_dir.join("user.jpg");
        let brain_fresh = fresh_sub.join("gen.jpg");
        let brain_hidden = hidden_sub.join("leak.png");
        let host_img = owner_life.join("private.jpg");

        std::fs::write(&out_img1, png_bytes).unwrap();
        std::fs::write(&out_img2, png_bytes).unwrap();
        std::fs::write(&fake_magic, b"NOT_AN_IMAGE_AT_ALL").unwrap();
        std::fs::write(&incoming_img, jpg_bytes).unwrap();
        std::fs::write(&brain_fresh, jpg_bytes).unwrap();
        std::fs::write(&brain_hidden, png_bytes).unwrap();
        std::fs::write(&host_img, jpg_bytes).unwrap();

        let now = std::time::SystemTime::now();
        let policy = LocalImagePolicy::guest_turn(out_dir.clone(), Some(brain_dir.clone()), now);
        let mut rem = policy.max_images_per_reply;

        // 1) out_img1 allowed (quota 2 -> 1)
        let m1 = build_qq_message_with_policy(
            &format!("[image:{}]", out_img1.display()),
            true,
            &tmp,
            &policy,
            &mut rem,
        );
        assert_eq!(m1.iter().count(), 1);
        assert_eq!(rem, Some(1));

        // 2) fresh brain image allowed (quota 1 -> 0)
        let m2 = build_qq_message_with_policy(
            &format!("[image:{}]", brain_fresh.display()),
            true,
            &tmp,
            &policy,
            &mut rem,
        );
        assert_eq!(m2.iter().count(), 1);
        assert_eq!(rem, Some(0));

        // 3) 3rd image rejected by per-reply quota
        let m3 = build_qq_message_with_policy(
            &format!("[image:{}]", out_img2.display()),
            true,
            &tmp,
            &policy,
            &mut rem,
        );
        assert!(is_message_empty(&m3));

        // Reset quota to test all security rejections
        let mut rem2 = policy.max_images_per_reply;
        assert!(is_message_empty(&build_qq_message_with_policy(
            &format!("[image:{}]", fake_magic.display()),
            true,
            &tmp,
            &policy,
            &mut rem2,
        )));
        assert!(is_message_empty(&build_qq_message_with_policy(
            &format!("[image:{}]", incoming_img.display()),
            true,
            &tmp,
            &policy,
            &mut rem2,
        )));
        assert!(is_message_empty(&build_qq_message_with_policy(
            &format!("[image:{}]", brain_hidden.display()),
            true,
            &tmp,
            &policy,
            &mut rem2,
        )));
        assert!(is_message_empty(&build_qq_message_with_policy(
            &format!("[image:{}]", host_img.display()),
            true,
            &tmp,
            &policy,
            &mut rem2,
        )));

        // Stale brain image (turn started in the future) must be rejected
        let future_policy = LocalImagePolicy::guest_turn(
            out_dir,
            Some(brain_dir),
            now + Duration::from_secs(60),
        );
        let mut rem3 = future_policy.max_images_per_reply;
        assert!(is_message_empty(&build_qq_message_with_policy(
            &format!("[image:{}]", brain_fresh.display()),
            true,
            &tmp,
            &future_policy,
            &mut rem3,
        )));

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn auto_recall_scope_handles_owner_private_safe_group_and_guests() {
        assert_eq!(auto_recall_scope(false, false, "上次说的日本乐队演唱会"), None);
        assert_eq!(auto_recall_scope(false, true, "上次说的日本乐队演唱会"), None);
        assert_eq!(auto_recall_scope(true, true, "上次说的日本乐队演唱会"), Some("safe-group"));
        assert_eq!(auto_recall_scope(true, false, "/a status"), None);
        assert_eq!(auto_recall_scope(true, false, "哈哈"), None);
        assert_eq!(auto_recall_scope(true, false, "   "), None);
        assert_eq!(auto_recall_scope(true, false, "上次说的日本乐队怎么样了"), Some("owner"));
    }

    #[test]
    fn resolves_local_images_safely_only_when_allowed() {
        let tmp = std::env::temp_dir().join(format!(
            "madoka-local-image-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let allowed_dir = tmp.join("allowed");
        let outside_dir = tmp.join("outside");
        std::fs::create_dir_all(&allowed_dir).unwrap();
        std::fs::create_dir_all(&outside_dir).unwrap();
        let good_img = allowed_dir.join("art.jpg");
        let bad_ext = allowed_dir.join("secret.env");
        let outside_img = outside_dir.join("escape.jpg");
        std::fs::write(&good_img, b"\xff\xd8\xff\xe0test").unwrap();
        std::fs::write(&bad_ext, b"SECRET=1").unwrap();
        std::fs::write(&outside_img, b"\xff\xd8\xff\xe0out").unwrap();

        let roots = [allowed_dir.as_path()];
        let tag = format!("[image:{}]", good_img.display());

        // Allowed in owner/private context
        let ok_msg = build_qq_message_with_options(&tag, false, &tmp, true, &roots);
        let segs: Vec<_> = ok_msg.iter().collect();
        assert_eq!(segs.len(), 1);
        assert_eq!(segs[0].kind, "image");
        assert!(segs[0].data.get("sub_type").is_none());
        assert!(
            segs[0]
                .data
                .get("file")
                .and_then(|v| v.as_str())
                .unwrap()
                .starts_with("base64://")
        );

        // Allowed in group chat too when allow_local_image is true (full_access/admin)
        let allowed_group_msg = build_qq_message_with_options(&tag, true, &tmp, true, &roots);
        assert_eq!(allowed_group_msg.iter().count(), 1);

        // Ignored when allow_local_image is false (guest)
        let denied_msg = build_qq_message_with_options(&tag, true, &tmp, false, &roots);
        assert!(is_message_empty(&denied_msg));

        // Non-image extension & outside root strictly rejected
        let bad_ext_tag = format!("[image:{}]", bad_ext.display());
        assert!(is_message_empty(&build_qq_message_with_options(
            &bad_ext_tag,
            false,
            &tmp,
            true,
            &roots
        )));
        let outside_tag = format!("[image:{}]", outside_img.display());
        assert!(is_message_empty(&build_qq_message_with_options(
            &outside_tag,
            false,
            &tmp,
            true,
            &roots
        )));

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn cleans_up_stale_dead_pid_media_dirs_only() {
        let base = std::env::temp_dir().join(format!(
            "madoka-media-reap-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let alive_dir = base.join(format!("turn-{}-1", std::process::id()));
        let dead_dir = base.join("turn-999999-2");
        std::fs::create_dir_all(alive_dir.join("incoming")).unwrap();
        std::fs::create_dir_all(dead_dir.join("incoming")).unwrap();
        std::fs::write(dead_dir.join("incoming/0_anim_frames.png"), b"png").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(
                dead_dir.join("incoming"),
                std::fs::Permissions::from_mode(0o555),
            );
            let _ = std::fs::set_permissions(&dead_dir, std::fs::Permissions::from_mode(0o555));
        }

        let removed = cleanup_stale_media_dirs_in(&base);
        assert_eq!(removed, 1);
        assert!(!dead_dir.exists());
        assert!(alive_dir.exists());

        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn parses_quoted_message_from_get_msg_payload() {
        let payload = serde_json::json!({
            "user_id": 200000i64,
            "sender": {
                "user_id": 200000i64,
                "nickname": "madoka",
                "card": ""
            },
            "message": [
                { "type": "text", "data": { "text": "第一句 " } },
                { "type": "at", "data": { "qq": "200002" } },
                { "type": "image", "data": { "file": "a.png" } }
            ],
            "raw_message": "fallback"
        });
        let q = parse_quoted_from_data(&payload).expect("should parse quote");
        assert_eq!(q.msg_id, None);
        assert!(q.has_images);
        assert_eq!(q.sender_id, Some(200000));
        assert_eq!(q.sender_name, "madoka");
        assert_eq!(q.text, "第一句 [at:200002] [图片]");
    }

    #[test]
    fn detects_noreply_marker_cleanly() {
        assert!(is_noreply_response("[[noreply]]"));
        assert!(is_noreply_response("  [[NOREPLY]] \n"));
        assert!(is_noreply_response("[[noreply]]。"));
        assert!(!is_noreply_response("好的收到"));
        assert!(!is_noreply_response("不是 [[noreply]] 这个意思"));
        assert_eq!(
            strip_stray_noreply_lines("正常回复内容\n[[noreply]]"),
            "正常回复内容"
        );
        assert_eq!(
            strip_stray_noreply_lines("不是 [[noreply]] 这个意思"),
            "不是 [[noreply]] 这个意思"
        );
    }

    #[test]
    fn strips_leaked_midstream_cot_without_false_positives() {
        let leaked = "对，就是 AMa-10！直接触发凯尔希拉满警惕呢\n\nWait — STOP!! CATCH THAT CLICHÉ!!\nI just wrote `拉满` in `拉满警惕`!! Good thing I always scan before outputting!\nReplace `拉满警惕` with `高度警惕`!\n\nLet's re-verify:\n对，就是 AMa-10！直接触发凯尔希高度警惕呢\n\nCheck every single word:\n- Any `。`? None!\n- Any Markdown? None!\n- Any AI clichés (`稳稳`, `拉满`)? None!\n\nReady!对，就是 AMa-10！直接触发凯尔希高度警惕，当场给你开一小时前文明历史宣讲呢";
        let (clean, stripped) = strip_leaked_cot(leaked);
        assert!(stripped);
        assert_eq!(
            clean,
            "对，就是 AMa-10！直接触发凯尔希高度警惕，当场给你开一小时前文明历史宣讲呢"
        );

        // Trailing self-check without post-Ready rewrite keeps original clean reply
        let trailing = "今晚去吃火锅吧\n\nCheck every single word:\n- Any `。`? None!\n- Any Markdown? None!\nReady!";
        let (clean_t, stripped_t) = strip_leaked_cot(trailing);
        assert!(stripped_t);
        assert_eq!(clean_t, "今晚去吃火锅吧");

        // Re-verify block without Ready! extracts revised paragraph
        let reverify = "旧草稿\n\nWait — STOP!! CATCH THAT CLICHÉ!!\nLet's re-verify:\n清爽的新回复呀\n\nCheck every single word:\n- Any Markdown? None!";
        let (clean_r, stripped_r) = strip_leaked_cot(reverify);
        assert!(stripped_r);
        assert_eq!(clean_r, "清爽的新回复呀");

        // XML thought tags stripped cleanly
        let xml = "<thought>Let me think quietly</thought>\n嗨，我在呢";
        let (clean_x, stripped_x) = strip_leaked_cot(xml);
        assert!(stripped_x);
        assert_eq!(clean_x, "嗨，我在呢");

        // Normal bilingual/code replies must NEVER be altered
        let normal = "Wait - 这个参数其实意思是 Ready! 状态码\n1. 先检查配置\n2. 再重启服务";
        let (clean_n, stripped_n) = strip_leaked_cot(normal);
        assert!(!stripped_n);
        assert_eq!(clean_n, normal);
    }

    #[test]
    fn formats_user_and_group_labels_without_duplicates() {
        assert_eq!(format_user_label(Some("Alice"), 100000001), "Alice（100000001）");
        assert_eq!(format_user_label(Some("100000001"), 100000001), "QQ 100000001");
        assert_eq!(format_user_label(Some("  "), 100000001), "QQ 100000001");
        assert_eq!(format_user_label(None, 100000001), "QQ 100000001");
        assert_eq!(
            format_group_label(Some("测试技术交流群"), 100005),
            "「测试技术交流群」（100005）"
        );
        assert_eq!(format_group_label(None, 100005), "100005");
    }

    #[test]
    fn parses_group_and_friend_recall_notices() {
        let group_json = serde_json::json!({
            "group_id": 100005i64,
            "user_id": 200000001i64,
            "operator_id": 200000001i64,
            "message_id": -100000001i64
        });
        assert_eq!(
            parse_recall_notice_fields("group_recall", &group_json),
            Some(RecallKey {
                scope: RecallScope::Group(100005),
                message_id: -100000001,
            })
        );

        let friend_json = serde_json::json!({
            "user_id": "200001",
            "message_id": "123456"
        });
        assert_eq!(
            parse_recall_notice_fields("friend_recall", &friend_json),
            Some(RecallKey {
                scope: RecallScope::Private(200001),
                message_id: 123456,
            })
        );

        assert_eq!(parse_recall_notice_fields("group_increase", &group_json), None);
    }

    #[test]
    fn recall_tracker_cancels_active_and_pre_recalled_requests() {
        let tracker = Arc::new(RecallTracker::new());
        let k1 = RecallKey {
            scope: RecallScope::Group(100005),
            message_id: 1001,
        };
        let k2 = RecallKey {
            scope: RecallScope::Group(100005),
            message_id: 1002,
        };

        let (rx1, guard1) = tracker.register(k1);
        let (rx2, _guard2) = tracker.register(k2);
        assert!(!is_cancelled(&rx1));
        assert!(!is_cancelled(&rx2));

        assert!(tracker.mark_recalled(k1));
        assert!(is_cancelled(&rx1));
        assert!(!is_cancelled(&rx2));

        // Dropping guard unregisters k1
        drop(guard1);
        assert!(!tracker.mark_recalled(k1));

        // Pre-recalled message before register returns cancelled immediately
        let k3 = RecallKey {
            scope: RecallScope::Private(200001),
            message_id: -999,
        };
        assert!(!tracker.mark_recalled(k3));
        let (rx3, guard3) = tracker.register(k3);
        assert!(is_cancelled(&rx3));
        assert!(guard3.is_none());
    }

    #[test]
    fn quoted_payload_without_image_sets_has_images_false_and_reads_msg_id() {
        let payload = serde_json::json!({
            "message_id": 987654,
            "user_id": 200001i64,
            "sender": { "user_id": 200001i64, "nickname": "Alice" },
            "message": [
                { "type": "reply", "data": { "id": "100000009" } },
                { "type": "text", "data": { "text": "纯文字" } }
            ]
        });
        let q = parse_quoted_from_data(&payload).unwrap();
        assert_eq!(q.msg_id, Some(987654));
        assert_eq!(q.reply_msg_id, Some(100000009));
        assert!(!q.has_images);
        assert_eq!(q.text, "纯文字");
    }

    #[test]
    fn resolves_empty_text_when_mentioning_bot_with_or_without_quote() {
        let quoted_at = resolve_effective_incoming_text("   ", true, false, false, false, false, false, true);
        assert_eq!(
            parse_incoming(true, true, false, &quoted_at),
            Some(Command::Ask("[引用了上述消息并仅 @ 了你，未附带额外文字]".into()))
        );

        let bare_at = resolve_effective_incoming_text("", true, false, false, false, false, false, false);
        assert_eq!(
            parse_incoming(true, true, false, &bare_at),
            Some(Command::Ask("[仅 @ 了你，未附带文字]".into()))
        );

        let no_at_empty = resolve_effective_incoming_text("  ", false, false, false, false, false, false, true);
        assert_eq!(parse_incoming(true, false, false, &no_at_empty), None);

        let direct_video = resolve_effective_incoming_text("", false, false, false, true, false, false, false);
        assert_eq!(direct_video, "[视频]");
        assert!(is_media_placeholder_text(&direct_video));

        let direct_file = resolve_effective_incoming_text("", false, false, false, false, true, false, false);
        assert_eq!(direct_file, "[文件]");
        assert!(is_media_placeholder_text(&direct_file));

        let direct_record = resolve_effective_incoming_text("", false, false, false, false, false, true, false);
        assert_eq!(direct_record, "[语音]");
        assert!(is_media_placeholder_text(&direct_record));

        let normal = resolve_effective_incoming_text("帮我看下", true, false, false, false, false, false, true);
        assert_eq!(
            parse_incoming(true, true, false, &normal),
            Some(Command::Ask("帮我看下".into()))
        );
    }

    #[test]
    fn detects_quoted_video_file_record_and_forward_visual_media() {
        let video_payload = serde_json::json!({
            "message_id": 100000010,
            "user_id": 100000002i64,
            "sender": { "user_id": 100000002i64, "nickname": "Bob" },
            "message": [
                { "type": "video", "data": { "file": "demo.mp4", "url": "https://example.com/a.mp4" } }
            ]
        });
        let q = parse_quoted_from_data(&video_payload).unwrap();
        assert!(!q.has_images);
        assert!(q.has_videos);
        assert!(!q.has_files);
        assert!(!q.has_records);
        assert!(q.has_visual_media());
        assert_eq!(q.text, "[视频]");

        let file_payload = serde_json::json!({
            "message_id": 100000011,
            "user_id": 100000002i64,
            "sender": { "user_id": 100000002i64, "nickname": "Bob" },
            "message": [
                { "type": "file", "data": { "name": "paper.pdf", "file_size": 1024 } }
            ]
        });
        let qf = parse_quoted_from_data(&file_payload).unwrap();
        assert!(!qf.has_images);
        assert!(!qf.has_videos);
        assert!(qf.has_files);
        assert!(!qf.has_records);
        assert!(qf.has_visual_media());
        assert_eq!(qf.text, "[文件]");

        let record_payload = serde_json::json!({
            "message_id": 100000012,
            "user_id": 100000002i64,
            "sender": { "user_id": 100000002i64, "nickname": "Bob" },
            "message": [
                { "type": "record", "data": { "file": "voice.amr" } }
            ]
        });
        let qr = parse_quoted_from_data(&record_payload).unwrap();
        assert!(!qr.has_images);
        assert!(!qr.has_videos);
        assert!(!qr.has_files);
        assert!(qr.has_records);
        assert!(qr.has_visual_media());
        assert_eq!(qr.text, "[语音]");

        assert!(expanded_forward_has_visual_media("[合并转发 (3条):\n  Bob(100000002): [视频]\n]"));
        assert!(expanded_forward_has_visual_media("[合并转发 (1条):\n  A: [图片:动画表情]\n]"));
        assert!(expanded_forward_has_visual_media("[合并转发 (1条):\n  A: [文件:report.pdf]\n]"));
        assert!(expanded_forward_has_visual_media("[合并转发 (1条):\n  A: [语音]\n]"));
        assert!(!expanded_forward_has_visual_media("[合并转发 (1条):\n  A: 纯文字\n]"));
    }

    #[test]
    fn group_admin_prompts_always_protect_privacy_but_only_advertise_available_tools() {
        use crate::runtime::RuntimeBackend::*;
        for backend in [OpenAiApi, ClaudeApi, AgyAcp, ClaudeAcp, CodexAppServer] {
            let mut cfg = crate::core::config::test_app_config();
            cfg.model_backend = backend;
            let runner = build_runtime(cfg).unwrap();
            let mut prompt = String::new();
            append_group_admin_hint(&mut prompt, runner.as_ref());
            assert!(prompt.contains("本会话由全群共享"));
            assert!(prompt.contains("严禁在群内输出密码、密钥、钱包或私聊隐私"));
            let expected = matches!(backend, AgyAcp | ClaudeAcp | CodexAppServer);
            for hint in ["完整工具权限", "qqcli", "life.py", "~/.madoka/"] {
                assert_eq!(prompt.contains(hint), expected, "{backend:?}: {hint}");
            }
        }
    }

    #[test]
    fn formats_dual_track_and_fallback_voice_record_prompt_entries() {
        let dual = DownloadedMedia {
            path: Some(PathBuf::from("/tmp/madoka-media/turn-1-1/incoming/rec_0/voice_0.mp3")),
            kind: DownloadedMediaKind::VoiceRecord {
                format: "mp3".to_string(),
                duration_secs: Some(4.6),
                transcript: Some("测试语音转文字内容".to_string()),
            },
        };
        let dual_line = format_downloaded_media_entry(false, &dual, true);
        assert!(dual_line.contains("当前消息语音(mp3，时长约4.6秒"));
        assert!(dual_line.contains("voice_0.mp3"));
        assert!(dual_line.contains("QQ官方语音转文字参考: 测试语音转文字内容"));
        assert!(dual_line.contains("read_file"));
        assert_eq!(
            format_downloaded_media_entry(true, &dual, false),
            "- [引用语音(mp3，时长约4.6秒，已通过隔离沙箱校验)]\n  QQ官方语音转文字参考: 测试语音转文字内容\n"
        );

        let text_only = DownloadedMedia {
            path: None,
            kind: DownloadedMediaKind::VoiceTranscriptOnly {
                transcript: "仅转文字兜底内容".to_string(),
            },
        };
        let text_line = format_downloaded_media_entry(true, &text_only, true);
        assert!(text_line.contains("引用语音转文字"));
        assert!(text_line.contains("仅转文字兜底内容"));
        assert!(!text_line.contains("/tmp/"));
    }

    #[test]
    fn temp_media_dir_cleans_nested_readonly_slices_on_drop() {
        let root_path = {
            let guard = TempMediaDir::new().expect("create TempMediaDir");
            let root = guard.path().to_path_buf();
            let quoted = root.join("quoted");
            let dl_sub = root.join("dl").join("msg-n100000011");
            std::fs::create_dir_all(&quoted).unwrap();
            std::fs::create_dir_all(&dl_sub).unwrap();
            let p1 = quoted.join("0_demo_video_frames.png");
            let p2 = dl_sub.join("0_demo_video_frames.png");
            std::fs::write(&p1, b"png1").unwrap();
            std::fs::write(&p2, b"png2").unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&p1, std::fs::Permissions::from_mode(0o444)).unwrap();
                std::fs::set_permissions(&p2, std::fs::Permissions::from_mode(0o444)).unwrap();
            }
            guard.lock_readonly();
            assert!(p1.exists() && p2.exists());
            root
        };
        assert!(!root_path.exists(), "TempMediaDir drop must delete all nested media slices");
    }

    #[test]
    fn merges_burst_prompts_and_dedups_quotes() {
        assert_eq!(
            merge_batch_prompts(&[("[图片]", true), ("怎么选呀", false)]),
            "怎么选呀"
        );
        assert_eq!(
            merge_batch_prompts(&[("第一句", false), ("第二句", false)]),
            "第一句\n第二句"
        );
        assert_eq!(
            merge_batch_prompts(&[("[图片]", true), ("[图片]", true)]),
            "[图片]"
        );

        let q1 = QuotedMessage {
            msg_id: Some(100),
            reply_msg_id: None,
            sender_id: Some(1),
            sender_name: "A".into(),
            text: "hello".into(),
            has_images: false,
            has_videos: false,
            has_files: false,
            has_records: false,
            has_forward_visual_media: false,
            raw_data: None,
        };
        let q2 = QuotedMessage {
            msg_id: Some(200),
            reply_msg_id: None,
            sender_id: Some(2),
            sender_name: "B".into(),
            text: "world".into(),
            has_images: false,
            has_videos: false,
            has_files: false,
            has_records: false,
            has_forward_visual_media: false,
            raw_data: None,
        };
        let merged = merge_batch_quotes(&[&[q1.clone()], &[q1, q2]]);
        assert_eq!(merged.len(), 2);
        assert_eq!(merged[0].msg_id, Some(100));
        assert_eq!(merged[1].msg_id, Some(200));
    }

    #[tokio::test]
    async fn combine_batch_cancel_fires_only_when_all_recalled() {
        let (tx1, rx1) = watch::channel(false);
        let (tx2, rx2) = watch::channel(false);
        let mut combined = combine_batch_cancel(vec![rx1, rx2]);
        assert!(!is_cancelled(&combined));

        let _ = tx1.send(true);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!is_cancelled(&combined));

        let _ = tx2.send(true);
        tokio::time::timeout(Duration::from_secs(1), wait_cancelled(&mut combined))
            .await
            .expect("combined cancel should fire when all items recalled");
        assert!(is_cancelled(&combined));
    }

    #[test]
    fn reads_incremental_progress_jsonl_without_torn_lines() {
        let guard = TempProgressFile::new().unwrap();
        let mut offset = 0usize;
        assert!(read_new_progress_messages(guard.path(), &mut offset).is_empty());

        std::fs::write(
            guard.path(),
            "{\"text\":\"代码改完啦，正在跑测试，继续中\"}\n{\"text\":\"未写完",
        )
        .unwrap();
        let first = read_new_progress_messages(guard.path(), &mut offset);
        assert_eq!(first, vec!["代码改完啦，正在跑测试，继续中"]);

        // Appending rest of second line completes it cleanly
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(guard.path())
            .unwrap();
        f.write_all("的第二句，还在继续\"}\n".as_bytes()).unwrap();
        let second = read_new_progress_messages(guard.path(), &mut offset);
        assert_eq!(second, vec!["未写完的第二句，还在继续"]);
        assert!(read_new_progress_messages(guard.path(), &mut offset).is_empty());
    }

    #[test]
    fn parses_input_status_and_adjusts_typing_debounce_deadline() {
        let typing_json = serde_json::json!({
            "notice_type": "notify",
            "sub_type": "input_status",
            "user_id": 200001i64,
            "event_type": 1,
            "status_text": "对方正在输入..."
        });
        assert_eq!(
            parse_input_status_notice("notify", &typing_json),
            Some(InputStatusNotice {
                user_id: 200001,
                event_type: 1,
            })
        );
        assert_eq!(parse_input_status_notice("group_recall", &typing_json), None);

        let t0 = Instant::now();
        let initial_deadline = t0 + Duration::from_secs(4);
        let t_now = t0 + Duration::from_secs(2);
        let extended =
            apply_typing_signal_to_deadline(t_now, t0, initial_deadline, 1, 5500, 20000, false)
                .expect("typing should extend deadline");
        assert!(extended > initial_deadline);
        assert!(extended <= t0 + Duration::from_secs(20));

        // Explicit stop typing tightens long deadline, respecting text (1600ms) vs media-only (2500ms) floor
        let tightened_text =
            apply_typing_signal_to_deadline(t_now, t0, extended, 0, 5500, 20000, false)
                .expect("stop typing should tighten deadline");
        assert!(tightened_text < extended);
        assert_eq!(tightened_text, t_now + Duration::from_millis(1600));

        let tightened_media =
            apply_typing_signal_to_deadline(t_now, t0, extended, 0, 5500, 20000, true)
                .expect("stop typing on media-only burst should keep gentler 2500ms floor");
        assert_eq!(tightened_media, t_now + Duration::from_millis(2500));
    }

    #[test]
    fn detects_gray_tip_notices_for_cache_recording() {
        let group_poke = serde_json::json!({
            "notice_type": "notify",
            "sub_type": "poke",
            "group_id": 900001i64,
            "user_id": 100001i64,
            "target_id": 100002i64,
            "raw_info": [{"type": "qq", "uid": "100001"}, {"type": "nor", "txt": "拍了拍"}]
        });
        assert!(is_gray_tip_notice("notify", &group_poke));

        let private_poke = serde_json::json!({
            "notice_type": "notify",
            "sub_type": "poke",
            "user_id": 200001i64,
            "target_id": 100001i64
        });
        assert!(is_gray_tip_notice("notify", &private_poke));

        let title_notice = serde_json::json!({
            "notice_type": "notify",
            "sub_type": "title",
            "group_id": 900001i64,
            "user_id": 100002i64,
            "title": "摸鱼达人"
        });
        assert!(is_gray_tip_notice("notify", &title_notice));

        let raw_info_custom = serde_json::json!({
            "notice_type": "notify",
            "sub_type": "custom_tip",
            "group_id": 900001i64,
            "raw_info": [{"type": "nor", "txt": "自定义灰字"}]
        });
        assert!(is_gray_tip_notice("notify", &raw_info_custom));

        let direct_gray_tip = serde_json::json!({
            "notice_type": "gray_tip",
            "group_id": 900001i64,
            "raw_info": [{"type": "nor", "txt": "撤回了一条消息"}]
        });
        assert!(is_gray_tip_notice("gray_tip", &direct_gray_tip));

        let input_status = serde_json::json!({
            "notice_type": "notify",
            "sub_type": "input_status",
            "user_id": 200001i64,
            "event_type": 1
        });
        assert!(!is_gray_tip_notice("notify", &input_status));

        let recall = serde_json::json!({
            "notice_type": "group_recall",
            "group_id": 900001i64,
            "message_id": 12345i64
        });
        assert!(!is_gray_tip_notice("group_recall", &recall));

        let empty_notify = serde_json::json!({
            "notice_type": "notify",
            "sub_type": "unknown"
        });
        assert!(!is_gray_tip_notice("notify", &empty_notify));
    }

    #[test]
    fn splits_reply_bubbles_cleanly_with_cap() {
        assert_eq!(
            split_reply_bubbles("第一句[[split]] 第二句 \n[[split]]\n第三句"),
            vec!["第一句", "第二句", "第三句"]
        );
        assert_eq!(split_reply_bubbles("单条消息"), vec!["单条消息"]);
        let many = "1[[split]]2[[split]]3[[split]]4[[split]]5[[split]]6[[split]]7[[split]]8";
        let capped = split_reply_bubbles(many);
        assert_eq!(capped.len(), MAX_REPLY_BUBBLES);
        assert_eq!(capped[5], "6\n7\n8");

        // short_mode trusts model-authored [[split]] boundaries without forced mid-sentence breaks
        let short_with_numbers = "【1. 切肉】肉先冷冻 15 分钟微硬，切一半用[[split]]【6. 出锅】倒回青椒，加 1 勺生抽和一丁点糖，翻匀 30 秒关火[[split]][sticker:hi]";
        let short_bubbles = split_reply_bubbles_with_mode(short_with_numbers, true);
        assert_eq!(
            short_bubbles,
            vec![
                "【1. 切肉】肉先冷冻 15 分钟微硬，切一半用",
                "【6. 出锅】倒回青椒，加 1 勺生抽和一丁点糖，翻匀 30 秒关火",
                "[sticker:hi]",
            ]
        );

        let many_short = "1[[split]]2[[split]]3[[split]]4[[split]]5[[split]]6[[split]]7[[split]]8[[split]]9[[split]]10";
        let uncapped_short = split_reply_bubbles_with_mode(many_short, true);
        assert_eq!(uncapped_short.len(), 10);

        let over_short_cap = (1..=18)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join("[[split]]");
        let capped_short = split_reply_bubbles_with_mode(&over_short_cap, true);
        assert_eq!(capped_short.len(), MAX_SHORT_REPLY_BUBBLES);
        assert_eq!(capped_short[MAX_SHORT_REPLY_BUBBLES - 1], "16\n17\n18");
    }

    #[test]
    fn active_turn_registry_interrupt_and_sending_phase_guard() {
        let reg = Arc::new(ActiveTurnRegistry::new());
        let key = "owner:private:200001";

        let (tid, int_rx, _bg_rx, guard) = reg.register_foreground(
            key,
            200001,
            "Alice".to_string(),
            true,
            Some("conv-1".to_string()),
            "跑一个长任务".to_string(),
            "跑一个长任务".to_string(),
            Vec::new(),
            Vec::new(),
            1,
        );
        reg.update_progress(key, tid, "正在编译".to_string());
        let snap = reg.snapshot(key).unwrap();
        assert_eq!(snap.latest_progress.as_deref(), Some("正在编译"));

        // Mismatched turn_id is rejected
        let (out_mis, _) = reg.try_interrupt(key, Some(tid + 999));
        assert_eq!(out_mis, InterruptOutcome::TurnMismatch);
        assert!(!is_cancelled(&int_rx));

        // SendingReply phase refuses interrupt
        reg.set_phase(key, tid, TurnPhase::SendingReply);
        let (out_send, _) = reg.try_interrupt(key, Some(tid));
        assert_eq!(out_send, InterruptOutcome::SendingReply);
        assert!(!is_cancelled(&int_rx));

        // Running phase accepts interrupt once, then rejects duplicate interrupts
        reg.set_phase(key, tid, TurnPhase::Running);
        let (out_ok, _) = reg.try_interrupt(key, Some(tid));
        assert_eq!(out_ok, InterruptOutcome::Interrupted);
        assert!(is_cancelled(&int_rx));

        let (out_dup, _) = reg.try_interrupt(key, Some(tid));
        assert_eq!(out_dup, InterruptOutcome::AlreadyInterrupted);

        drop(guard);
        assert!(reg.snapshot(key).is_none());
    }

    #[test]
    fn active_turn_registry_detach_swaps_lock_and_tracks_background_count() {
        let reg = Arc::new(ActiveTurnRegistry::new());
        let key = "owner:group:100";

        let lock1 = reg.foreground_lock(key);
        let _fg_guard1 = lock1.try_lock().expect("initial lock should be free");
        let (tid1, _int_rx1, bg_rx1, guard1) = reg.register_foreground(
            key,
            200001,
            "Alice".to_string(),
            true,
            Some("conv-old".to_string()),
            "旧任务".to_string(),
            "旧任务".to_string(),
            Vec::new(),
            Vec::new(),
            1,
        );

        let (old_snap, lock2) = reg
            .detach_to_background(key, Some(tid1))
            .expect("detach should succeed");
        assert_eq!(old_snap.turn_id, tid1);
        assert!(*bg_rx1.borrow());
        assert!(!Arc::ptr_eq(&lock1, &lock2));
        assert!(Arc::ptr_eq(&lock2, &reg.foreground_lock(key)));
        assert!(lock2.try_lock().is_ok(), "new foreground lock must be immediately free");
        assert_eq!(reg.background_count(key), 1);
        assert!(reg.snapshot(key).is_none());

        drop(guard1);
        assert_eq!(reg.background_count(key), 0);
    }

    #[test]
    fn active_turn_registry_side_notes_drain_and_cap() {
        let reg = Arc::new(ActiveTurnRegistry::new());
        let key = "owner:private:200001";
        for i in 0..7 {
            reg.push_side_note(
                key,
                "Alice".to_string(),
                format!("问题{i}"),
                format!("回答{i}"),
            );
        }
        let notes = reg.drain_side_notes(key);
        assert_eq!(notes.len(), MAX_SIDE_NOTES_PER_CHAT);
        assert_eq!(notes[0].prompt_preview, "问题2");
        assert_eq!(notes[4].prompt_preview, "问题6");
        assert!(reg.drain_side_notes(key).is_empty());
    }

    #[tokio::test]
    async fn combine_any_cancel_fires_on_either_signal() {
        let (_tx_a, rx_a) = watch::channel(false);
        let (tx_b, rx_b) = watch::channel(false);
        let mut combined = combine_any_cancel(rx_a, rx_b);
        assert!(!is_cancelled(&combined));
        let _ = tx_b.send(true);
        tokio::time::timeout(Duration::from_secs(1), wait_cancelled(&mut combined))
            .await
            .expect("combined cancel should fire when either sender triggers");
        assert!(is_cancelled(&combined));
    }

    #[test]
    fn formats_bg_jobs_summary_and_parses_wakeup_event() {
        let base = std::env::temp_dir().join(format!(
            "madoka-bg-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let j1 = base.join("job-001");
        std::fs::create_dir_all(&j1).unwrap();
        std::fs::write(
            j1.join("job.json"),
            r#"{"id":"job-001","title":"Goldbach 5-thread","status":"running","created_at":"2026-11-30T02:35:00+08:00","tasks":[{"name":"t1","status":"done"},{"name":"t2","status":"running"}]}"#,
        )
        .unwrap();
        assert_eq!(running_bg_jobs_count_in(&base), 1);
        let text = format_bg_jobs_summary_in(&base);
        assert!(text.contains("job-001"));
        assert!(text.contains("完成 1/2（进行中 1）"));
        let _ = std::fs::remove_dir_all(&base);

        let ev: WakeupEvent = serde_json::from_str(
            r#"{"id":"w1","chat_key":"owner:private:200001","target_qq":200001,"source":"madoka-bg","title":"5 tasks","prompt":"all done"}"#,
        )
        .unwrap();
        assert_eq!(ev.id, "w1");
        assert_eq!(ev.target_qq, Some(200001));
        assert_eq!(ev.group_id, None);
    }

    #[test]
    fn active_turn_registry_side_branch_cap_and_raii_release() {
        let reg = Arc::new(ActiveTurnRegistry::new());
        let key = "owner:private:200001";

        let guard1 = reg
            .try_acquire_side_branch(key)
            .expect("first side branch should succeed");
        assert!(
            reg.try_acquire_side_branch(key).is_none(),
            "second concurrent side branch should be capped"
        );
        drop(guard1);

        let guard2 = reg
            .try_acquire_side_branch(key)
            .expect("side branch slot should be released on drop");
        drop(guard2);
    }

    #[test]
    fn active_turn_registry_queued_batch_coalescing_same_and_diff_sender() {
        let reg = Arc::new(ActiveTurnRegistry::new());
        let key = "owner:group:100";
        let (_tx1, rx1) = watch::channel(false);
        let (_tx2, rx2) = watch::channel(false);
        let (_tx3, rx3) = watch::channel(false);

        let is_leader_1 = reg.enqueue_or_coalesce_queued(
            key,
            PendingQueuedBatch {
                sender_id: 200001,
                full_access: true,
                event: None,
                prompt: "[图片]".to_string(),
                is_media_placeholder: true,
                quoted_chain: Vec::new(),
                incoming_img_ids: vec![101],
                merged_count: 1,
                recall_key: RecallKey {
                    scope: RecallScope::Private(200001),
                    message_id: 101,
                },
                extra_context: None,
                cancel_rxs: vec![rx1],
                recall_guards: Vec::new(),
            },
        );
        assert!(is_leader_1);

        // Same sender follow-up coalesces into the first pending batch
        let is_leader_2 = reg.enqueue_or_coalesce_queued(
            key,
            PendingQueuedBatch {
                sender_id: 200001,
                full_access: true,
                event: None,
                prompt: "我走回去刚好6公里".to_string(),
                is_media_placeholder: false,
                quoted_chain: Vec::new(),
                incoming_img_ids: vec![101, 102],
                merged_count: 1,
                recall_key: RecallKey {
                    scope: RecallScope::Private(200001),
                    message_id: 102,
                },
                extra_context: None,
                cancel_rxs: vec![rx2],
                recall_guards: Vec::new(),
            },
        );
        assert!(!is_leader_2);

        // Different sender forms a separate queued batch
        let is_leader_3 = reg.enqueue_or_coalesce_queued(
            key,
            PendingQueuedBatch {
                sender_id: 999999,
                full_access: false,
                event: None,
                prompt: "另一个人问问题".to_string(),
                is_media_placeholder: false,
                quoted_chain: Vec::new(),
                incoming_img_ids: Vec::new(),
                merged_count: 1,
                recall_key: RecallKey {
                    scope: RecallScope::Private(999999),
                    message_id: 103,
                },
                extra_context: None,
                cancel_rxs: vec![rx3],
                recall_guards: Vec::new(),
            },
        );
        assert!(is_leader_3);

        let first = reg.pop_next_queued(key).expect("first batch");
        assert_eq!(first.sender_id, 200001);
        assert_eq!(first.prompt, "我走回去刚好6公里");
        assert_eq!(first.incoming_img_ids, vec![101, 102]);
        assert_eq!(first.merged_count, 2);
        assert!(!first.is_media_placeholder);

        let second = reg.pop_next_queued(key).expect("second batch");
        assert_eq!(second.sender_id, 999999);
        assert_eq!(second.prompt, "另一个人问问题");
        assert!(reg.pop_next_queued(key).is_none());
    }

    #[test]
    fn fast_supersede_same_sender_and_merge_behavior() {
        let mut snap = ActiveTurnSnapshot {
            turn_id: 1,
            sender_id: 200001,
            sender_label: "Alice".to_string(),
            uses_owner_storage: true,
            conversation_id: Some("conv-1".to_string()),
            prompt_preview: "[图片]".to_string(),
            full_prompt: "[图片]".to_string(),
            is_media_placeholder: true,
            quoted_chain: Vec::new(),
            incoming_img_msg_ids: vec![501],
            merged_count: 1,
            started_at: Instant::now(),
            phase: TurnPhase::Running,
            latest_progress: None,
        };

        // Lightweight read-only image viewing -> fast supersede allowed
        assert!(should_fast_supersede_same_sender(
            &snap,
            Some("- [工具] read_file(/tmp/img.jpg)"),
            "我倒是挺喜欢长走走的"
        ));

        // Progress inquiry must NOT supersede
        assert!(!should_fast_supersede_same_sender(&snap, None, "好了没"));
        assert!(!should_fast_supersede_same_sender(&snap, None, "进度怎么样了"));

        // Side-effect tool in transcript must NOT supersede
        assert!(!should_fast_supersede_same_sender(
            &snap,
            Some("- [工具] run_command(cargo build)"),
            "再加一条补充"
        ));
        assert!(!should_fast_supersede_same_sender(
            &snap,
            Some("- [工具] edit_file(/opt/madoka/src/main.rs)"),
            "补充一句"
        ));

        // Progress already reported -> must NOT supersede
        snap.latest_progress = Some("已经改完代码准备编译".to_string());
        assert!(!should_fast_supersede_same_sender(&snap, None, "顺便看看这个"));
        snap.latest_progress = None;

        // SendingReply phase -> must NOT supersede
        snap.phase = TurnPhase::SendingReply;
        assert!(!should_fast_supersede_same_sender(&snap, None, "再补充一句"));
        snap.phase = TurnPhase::Running;

        // Merging superseded [图片] turn with incoming follow-up keeps image IDs & drops placeholder text
        let (merged_p, _merged_q, merged_imgs, merged_n) = merge_superseded_into_incoming(
            &snap,
            "我倒是挺喜欢长走走的",
            &[],
            &[501, 502],
            1,
        );
        assert_eq!(merged_p, "我倒是挺喜欢长走走的");
        assert_eq!(merged_imgs, vec![501, 502]);
        assert_eq!(merged_n, 2);

        // Merging two text turns joins them with a newline
        snap.full_prompt = "刚拍完照".to_string();
        snap.is_media_placeholder = false;
        let (merged_p2, _, merged_imgs2, merged_n2) =
            merge_superseded_into_incoming(&snap, "走回去刚好6公里", &[], &[], 2);
        assert_eq!(merged_p2, "刚拍完照\n走回去刚好6公里");
        assert_eq!(merged_imgs2, vec![501]);
        assert_eq!(merged_n2, 3);
    }

    #[test]
    fn detects_qq_auto_friend_greetings_accurately() {
        assert!(is_auto_friend_greeting(
            "我是来自群“测试群”的室友：8张4090算法  我:臭后端，，，就很",
            None
        ));
        assert!(is_auto_friend_greeting(
            "我通过了你的朋友验证请求，现在我们可以开始聊天了",
            None
        ));
        assert!(is_auto_friend_greeting("你好呀我是同学", Some("你好呀我是同学")));
        assert!(!is_auto_friend_greeting("👀", Some("你好呀我是同学")));
        assert!(!is_auto_friend_greeting("你好呀小圆", None));
    }

    #[test]
    fn group_name_cache_respects_ttl_and_preserves_stale_fallback() {
        let ttl = Duration::from_secs(86_400);
        let cache = GroupNameCache::new(ttl);
        let t0 = Instant::now();
        assert_eq!(cache.get_fresh(100004, t0), None);
        cache.put(100004, "测试群".to_string(), t0);
        assert_eq!(
            cache.get_fresh(100004, t0 + Duration::from_secs(3600)).as_deref(),
            Some("测试群")
        );
        assert_eq!(cache.get_fresh(100004, t0 + ttl), None);
        assert_eq!(cache.get_stale(100004).as_deref(), Some("测试群"));
        cache.put(100004, "测试群（改名版）".to_string(), t0 + ttl);
        assert_eq!(
            cache.get_fresh(100004, t0 + ttl + Duration::from_secs(1)).as_deref(),
            Some("测试群（改名版）")
        );
    }

    #[test]
    fn resolves_group_quote_target_for_pure_summon_and_explicit_overrides() {
        let q = QuotedMessage {
            msg_id: Some(-100000020),
            reply_msg_id: None,
            sender_id: Some(100000003),
            sender_name: "Charlie".to_string(),
            text: "有人知道这个数字长得像啥吗".to_string(),
            has_images: false,
            has_videos: false,
            has_files: false,
            has_records: false,
            has_forward_visual_media: false,
            raw_data: None,
        };
        // Pure quote-summon with @other or placeholder auto-redirects quote to original message
        assert_eq!(
            resolve_group_quote_target(100000021, "[at:100000003] ", &[q.clone()], QuoteOverride::Auto),
            Some(-100000020)
        );
        assert_eq!(
            resolve_group_quote_target(100000021, PURE_QUOTE_PLACEHOLDER, &[q.clone()], QuoteOverride::Auto),
            Some(-100000020)
        );
        // Normal question with text quotes the triggering message
        assert_eq!(
            resolve_group_quote_target(100000021, "[at:100000003] 这是啥意思", &[q.clone()], QuoteOverride::Auto),
            Some(100000021)
        );
        // Explicit [reply:ID] and [noquote] overrides
        let (ov1, body1) = extract_quote_override("[reply:-100000020] [at:100000003] 你好");
        assert_eq!(ov1, QuoteOverride::Msg(-100000020));
        assert_eq!(body1, "[at:100000003] 你好");
        assert_eq!(
            resolve_group_quote_target(100000021, "帮他答一下", &[q.clone()], ov1),
            Some(-100000020)
        );

        let (ov2, body2) = extract_quote_override("[noquote] 顺口说一句");
        assert_eq!(ov2, QuoteOverride::None);
        assert_eq!(body2, "顺口说一句");
        assert_eq!(
            resolve_group_quote_target(100000021, "帮他答一下", &[q], ov2),
            None
        );

        // Prepending reply places reply segment at index 0
        let msg = build_qq_message("[at:100000003] 测试", true);
        let quoted = prepend_reply_segment(msg, -100000020);
        let kinds: Vec<&str> = quoted.iter().map(|s| s.kind.as_str()).collect();
        assert_eq!(kinds, vec!["reply", "at", "text"]);
    }

    #[test]
    fn group_context_buffer_tracks_incremental_cursors_recalls_and_limits() {
        let buf = GroupContextBuffer::new();
        let gid = 100001;
        let owner_key = "owner:group:100001";
        let guest_key = "guest:group:100001";

        // Two ambient messages and one recalled message
        buf.record(
            gid,
            64,
            101,
            1733764440,
            200002,
            "Bob".to_string(),
            Some("Alice".to_string()),
            "我没钱啊".to_string(),
            None,
        );
        buf.record(
            gid,
            64,
            102,
            1733764450,
            200001,
            "Alice".to_string(),
            None,
            "撤回测试".to_string(),
            None,
        );
        buf.record(
            gid,
            64,
            103,
            1733764460,
            200001,
            "Alice".to_string(),
            None,
            "买 100一杯也能买".to_string(),
            None,
        );
        // Triggering message for owner_key (should be excluded for owner_key, visible to guest_key)
        buf.record(
            gid,
            64,
            104,
            1733764470,
            200001,
            "Alice".to_string(),
            None,
            "@我 看看这个".to_string(),
            Some(owner_key.to_string()),
        );
        assert!(buf.remove_message(gid, 102));

        // First peek for owner_key sees 101 and 103 (skips recalled 102 and self-triggered 104)
        let snap1 = buf.peek_unseen(gid, owner_key, false, 30, 3000, 104);
        assert_eq!(snap1.entries.len(), 2);
        assert_eq!(snap1.entries[0].message_id, 101);
        assert_eq!(snap1.entries[1].message_id, 103);
        let rendered = format_group_context_block(&snap1, true).expect("non-empty block");
        assert!(rendered.contains("Bob(200002) [回复 Alice]: 我没钱啊"));
        assert!(rendered.contains("Alice(200001): 买 100一杯也能买"));
        assert!(!rendered.contains("撤回测试"));

        // Side branch peeking does not advance owner cursor; commit advances it
        buf.mark_seen(owner_key, snap1.up_to_seq);
        let snap_empty = buf.peek_unseen(gid, owner_key, false, 30, 3000, 105);
        assert!(snap_empty.entries.is_empty());

        // Guest session in the same group has its own cursor and sees 101, 103, AND 104
        let snap_guest = buf.peek_unseen(gid, guest_key, false, 30, 3000, 999);
        assert_eq!(snap_guest.entries.len(), 3);
        assert_eq!(snap_guest.entries[2].message_id, 104);

        // Fresh session / side branch with ignore_cursor=true still sees recent history
        let snap_fresh = buf.peek_unseen(gid, owner_key, true, 1, 3000, 104);
        assert_eq!(snap_fresh.entries.len(), 1);
        assert_eq!(snap_fresh.entries[0].message_id, 103);
        assert_eq!(snap_fresh.truncated_count, 1);

        // New message after commit is picked up incrementally without duplicates
        buf.record(
            gid,
            64,
            106,
            1733764500,
            200002,
            "Bob".to_string(),
            None,
            "再来一杯".to_string(),
            None,
        );
        let snap_inc = buf.peek_unseen(gid, owner_key, false, 30, 3000, 107);
        assert_eq!(snap_inc.entries.len(), 1);
        assert_eq!(snap_inc.entries[0].message_id, 106);
    }

    #[test]
    fn parses_strips_and_scopes_poke_tags_safely() {
        // Valid & invalid poke tags in parse_at_parts
        let parts = parse_at_parts("戳你 [poke] 和 [poke:100000001] 非法 [poke:all] [poke:123]");
        assert_eq!(
            parts,
            vec![
                MsgPart::Text("戳你 "),
                MsgPart::Poke(None),
                MsgPart::Text(" 和 "),
                MsgPart::Poke(Some("100000001")),
                MsgPart::Text(" 非法 [poke:all] [poke:123]"),
            ]
        );

        // Standalone poke tag yields empty QQ message in both group and private chat
        assert!(is_message_empty(&build_qq_message("[poke]", true)));
        assert!(is_message_empty(&build_qq_message("  [poke:100000001]  ", true)));
        assert!(is_message_empty(&build_qq_message("[poke]", false)));

        // Inline poke tag is stripped without leaking literal tag or ugly boundary spaces
        let group_msg = build_qq_message("[poke:100000001] 戳到你啦", true);
        assert_eq!(group_msg.to_human_string(), "戳到你啦");
        let priv_msg = build_qq_message("戳回去啦 [poke]", false);
        assert_eq!(priv_msg.to_human_string(), "戳回去啦");

        // Standalone poke bubble is preserved as its own bubble in short_mode
        let short_bubbles = split_reply_bubbles_with_mode("戳你一下[[split]][poke:100000001]", true);
        assert_eq!(short_bubbles, vec!["戳你一下", "[poke:100000001]"]);

        // Group scope: [poke] -> sender, [poke:QQ] -> specified member, dedup + max 2 per reply
        let mut seen = HashSet::new();
        let group_scope = PokeScope::Group {
            group_id: 100005,
            default_user_id: Some(200001),
        };
        let actions = collect_poke_actions_for_bubble(
            "[poke:100000001] [poke:100000001] [poke] [poke:100000004]",
            group_scope,
            &mut seen,
        );
        assert_eq!(
            actions,
            vec![
                PokeAction::Group {
                    group_id: 100005,
                    user_id: 100000001
                },
                PokeAction::Group {
                    group_id: 100005,
                    user_id: 200001
                },
            ]
        );
        // Subsequent bubble in the same reply hits the per-reply cap
        let more = collect_poke_actions_for_bubble("[poke:100000004]", group_scope, &mut seen);
        assert!(more.is_empty());

        // Private scope: allows [poke] and [poke:peer_qq], strictly rejects cross-user QQ
        let mut priv_seen = HashSet::new();
        let priv_scope = PokeScope::Private {
            peer_user_id: 200002,
        };
        let priv_actions = collect_poke_actions_for_bubble(
            "[poke:200001] [poke] [poke:200002]",
            priv_scope,
            &mut priv_seen,
        );
        assert_eq!(
            priv_actions,
            vec![PokeAction::Friend { user_id: 200002 }]
        );

        // Disabled scope (e.g. temp session) ignores all pokes
        let mut disabled_seen = HashSet::new();
        assert!(
            collect_poke_actions_for_bubble("[poke] [poke:100000001]", PokeScope::Disabled, &mut disabled_seen)
                .is_empty()
        );
    }

    #[test]
    fn strip_light_markdown_cleans_bold_and_fences_without_collateral_damage() {
        assert_eq!(
            strip_light_markdown("这是 **重点** 和 **另一个重点** 哦"),
            "这是 重点 和 另一个重点 哦"
        );
        assert_eq!(
            strip_light_markdown("第**1**步：(**重要**) 和 (可选)**PCoffset9**"),
            "第1步：(重要) 和 (可选)PCoffset9"
        );
        assert_eq!(
            strip_light_markdown("代码在这：\n```rust\nlet x = 2**8 + 2**16;\n```\n完事啦 (*ˊᗜˋ*)"),
            "代码在这：\nlet x = 2**8 + 2**16;\n完事啦 (*ˊᗜˋ*)"
        );
        assert_eq!(
            strip_light_markdown("行内 ```hello``` 测试"),
            "行内 hello 测试"
        );
        // Preserves single *, kaomoji, power ops, URLs, 3+ asterisks, unpaired **
        assert_eq!(
            strip_light_markdown("(*ˊᗜˋ*) 2 * 3 = 6，2**8 + 2**16，(a+b)**2 + (c+d)**2"),
            "(*ˊᗜˋ*) 2 * 3 = 6，2**8 + 2**16，(a+b)**2 + (c+d)**2"
        );
        assert_eq!(
            strip_light_markdown("看这里 https://example.com/**foo** 和 ***** 还有单边**星号"),
            "看这里 https://example.com/**foo** 和 ***** 还有单边**星号"
        );
        // Integrated with build_qq_message (both private and group paths)
        let priv_msg = build_qq_message("**你好呀** (*ˊᗜˋ*)\n```\ncargo test\n```", false);
        assert_eq!(priv_msg.to_human_string(), "你好呀 (*ˊᗜˋ*)\ncargo test");
        let group_msg = build_qq_message("[at:200001] **搞定啦**", true);
        assert!(group_msg.to_human_string().contains("搞定啦"));
        assert!(!group_msg.to_human_string().contains("**"));
    }

    #[test]
    fn format_face_and_mface_segments_preserve_qq_descriptions() {
        assert_eq!(
            format_face_segment(&serde_json::json!({
                "id": "476",
                "resultId": "",
                "text": "/不是吧"
            })),
            "[大表情:不是吧]"
        );
        assert_eq!(
            format_face_segment(&serde_json::json!({
                "id": "178",
                "text": "/斜眼笑"
            })),
            "[表情:斜眼笑]"
        );
        assert_eq!(
            format_face_segment(&serde_json::json!({
                "id": "476",
                "resultId": ""
            })),
            "[大表情:476]"
        );
        assert_eq!(
            format_face_segment(&serde_json::json!({
                "id": "14",
                "raw": { "faceText": "/微笑" }
            })),
            "[表情:微笑]"
        );
        assert_eq!(
            format_mface_segment(&serde_json::json!({
                "summary": "[贴贴]"
            })),
            "[表情:[贴贴]]"
        );
    }

    #[test]
    fn group_forward_threshold_counts_visible_text_and_builds_onebot_nodes() {
        let mut msg1 = Message::new();
        msg1.push_at("200001");
        msg1.push_text("你好世界，测试第一条气泡内容"); // 14 chars
        let mut msg2 = Message::new();
        msg2.push_text("第二条气泡补充说明"); // 9 chars
        let mut img_only = Message::new();
        img_only.push(Segment {
            kind: "image".to_string(),
            data: serde_json::json!({ "file": "base64://AAA=" }),
        });

        let refs = vec![&msg1, &msg2, &img_only];
        assert_eq!(visible_text_chars(&refs), 23);
        assert!(!should_fold_group_reply(&refs, None));
        assert!(!should_fold_group_reply(&refs, Some(0)));
        assert!(!should_fold_group_reply(&refs, Some(24)));
        assert!(should_fold_group_reply(&refs, Some(23)));
        assert!(should_fold_group_reply(&refs, Some(10)));

        // Pure media replies have 0 visible text chars and never fold.
        assert_eq!(visible_text_chars(&[&img_only]), 0);
        assert!(!should_fold_group_reply(&[&img_only], Some(1)));

        let empty = Message::new();
        let payload = build_group_forward_payload(
            100001,
            3000000001,
            "bot",
            &[&msg1, &empty, &msg2],
        );
        assert_eq!(payload["group_id"], 100001);
        let nodes = payload["messages"].as_array().unwrap();
        assert_eq!(nodes.len(), 2);
        assert_eq!(nodes[0]["type"], "node");
        assert_eq!(nodes[0]["data"]["user_id"], "3000000001");
        assert_eq!(nodes[0]["data"]["uin"], "3000000001");
        assert_eq!(nodes[0]["data"]["nickname"], "bot");
        assert_eq!(nodes[0]["data"]["name"], "bot");
        let segs0 = nodes[0]["data"]["content"].as_array().unwrap();
        assert_eq!(segs0.len(), 2);
        assert_eq!(segs0[0]["type"], "at");
        assert_eq!(segs0[1]["type"], "text");
        assert_eq!(segs0[1]["data"]["text"], "你好世界，测试第一条气泡内容");
    }

    #[test]
    fn group_forward_threshold_hint_formats_only_positive_thresholds() {
        assert_eq!(format_group_forward_threshold_hint(None), None);
        assert_eq!(format_group_forward_threshold_hint(Some(0)), None);
        let hint = format_group_forward_threshold_hint(Some(400)).unwrap();
        assert!(hint.contains("400"));
        assert!(hint.contains("合并转发"));
        assert!(hint.ends_with('\n'));
    }

    #[test]
    fn parse_group_ban_notice_handles_self_whole_group_and_ignores_others() {
        let self_ban = serde_json::json!({
            "notice_type": "group_ban",
            "sub_type": "ban",
            "group_id": 100001,
            "operator_id": 200001,
            "user_id": 300001,
            "duration": 60,
            "self_id": 300001
        });
        assert_eq!(
            parse_group_ban_notice("group_ban", &self_ban, 300001),
            Some(GroupBanNotice {
                group_id: 100001,
                self_id: 300001,
                operator_id: Some(200001),
                kind: GroupBanKind::SelfBan,
                is_ban: true,
                duration_secs: 60,
            })
        );

        let self_lift = serde_json::json!({
            "notice_type": "group_ban",
            "sub_type": "lift_ban",
            "group_id": 100001,
            "operator_id": 200001,
            "user_id": 300001,
            "duration": 0,
            "self_id": 300001
        });
        assert_eq!(
            parse_group_ban_notice("group_ban", &self_lift, 300001),
            Some(GroupBanNotice {
                group_id: 100001,
                self_id: 300001,
                operator_id: Some(200001),
                kind: GroupBanKind::SelfBan,
                is_ban: false,
                duration_secs: 0,
            })
        );

        // SnowLuma maps 0xFFFFFFFF whole-group ban duration to i32::MAX (2147483647) with user_id=0.
        let whole_ban = serde_json::json!({
            "notice_type": "group_ban",
            "sub_type": "ban",
            "group_id": 100001,
            "operator_id": 200001,
            "user_id": 0,
            "duration": 2147483647,
            "self_id": 300001
        });
        assert_eq!(
            parse_group_ban_notice("group_ban", &whole_ban, 300001),
            Some(GroupBanNotice {
                group_id: 100001,
                self_id: 300001,
                operator_id: Some(200001),
                kind: GroupBanKind::WholeGroupBan,
                is_ban: true,
                duration_secs: 2147483647,
            })
        );

        let whole_lift = serde_json::json!({
            "notice_type": "group_ban",
            "sub_type": "lift_ban",
            "group_id": 100001,
            "operator_id": 200001,
            "user_id": 0,
            "duration": 0,
            "self_id": 300001
        });
        assert_eq!(
            parse_group_ban_notice("group_ban", &whole_lift, 300001),
            Some(GroupBanNotice {
                group_id: 100001,
                self_id: 300001,
                operator_id: Some(200001),
                kind: GroupBanKind::WholeGroupBan,
                is_ban: false,
                duration_secs: 0,
            })
        );

        // Finite duration with user_id=0 happens when an unrelated member's UID fails resolution;
        // must NOT be misclassified as a whole-group ban.
        let unresolved_other_ban = serde_json::json!({
            "notice_type": "group_ban",
            "sub_type": "ban",
            "group_id": 100001,
            "operator_id": 200001,
            "user_id": 0,
            "duration": 600,
            "self_id": 300001
        });
        assert_eq!(
            parse_group_ban_notice("group_ban", &unresolved_other_ban, 300001),
            None
        );

        // Another member getting banned must be ignored.
        let other_ban = serde_json::json!({
            "notice_type": "group_ban",
            "sub_type": "ban",
            "group_id": 100001,
            "operator_id": 200001,
            "user_id": 200002,
            "duration": 120,
            "self_id": 300001
        });
        assert_eq!(parse_group_ban_notice("group_ban", &other_ban, 300001), None);

        // Non group_ban notice must be ignored.
        assert_eq!(parse_group_ban_notice("group_recall", &self_ban, 300001), None);
    }

    #[test]
    fn group_mute_tracker_dedups_explicit_lift_and_timer_expiry_and_isolates_channels() {
        let tracker = GroupMuteTracker::new();
        let t0 = Instant::now();
        let old_rx = tracker.cancel_receiver(100001);
        assert!(!is_cancelled(&old_rx));
        assert!(!tracker.is_muted(100001));

        // Self-ban broadcasts cancellation immediately to pre-ban subscribers.
        let (newly_muted, gen1) = tracker.record_ban(
            100001,
            GroupBanKind::SelfBan,
            Some(200001),
            60,
            t0,
        );
        assert!(newly_muted);
        assert!(tracker.is_muted(100001));
        assert!(is_cancelled(&old_rx));

        tracker.attach_interrupted_info(
            100001,
            GroupMuteInterruptedInfo {
                had_active_foreground: true,
                interrupted_preview: Some("测试被打断的话题".to_string()),
                interrupted_sender: Some("测试群友(200002)".to_string()),
                cancelled_queued: 1,
                cancelled_bursts: 0,
                cancelled_proactive: false,
            },
        );

        // Explicit lift transitions to unmuted and swaps in a fresh non-cancelled channel,
        // while keeping `old_rx` permanently cancelled.
        let ev = tracker
            .record_lift(
                100001,
                GroupBanKind::SelfBan,
                Some(200001),
                t0 + Duration::from_secs(15),
            )
            .expect("should emit unmute event on explicit lift");
        assert_eq!(ev.reason, UnmuteReason::ExplicitLift);
        assert_eq!(ev.muted_duration_secs, 15);
        assert_eq!(ev.requested_duration_secs, 60);
        assert!(ev.interrupted.as_ref().is_some_and(|i| i.had_active_foreground));
        assert!(!tracker.is_muted(100001));
        assert!(is_cancelled(&old_rx));
        let fresh_rx = tracker.cancel_receiver(100001);
        assert!(!is_cancelled(&fresh_rx));

        // Stale timer firing later must NOT double-trigger.
        assert!(
            tracker
                .record_self_ban_expired(100001, gen1, t0 + Duration::from_secs(62))
                .is_none()
        );

        // Renewed ban invalidates older timer generation; natural expiry triggers once and
        // suppresses any subsequent duplicate lift_ban.
        let (_, gen2) = tracker.record_ban(
            100001,
            GroupBanKind::SelfBan,
            Some(200001),
            60,
            t0 + Duration::from_secs(70),
        );
        let (newly_renewed, gen3) = tracker.record_ban(
            100001,
            GroupBanKind::SelfBan,
            Some(200001),
            120,
            t0 + Duration::from_secs(80),
        );
        assert!(!newly_renewed);
        assert!(
            tracker
                .record_self_ban_expired(100001, gen2, t0 + Duration::from_secs(132))
                .is_none()
        );
        let exp_ev = tracker
            .record_self_ban_expired(100001, gen3, t0 + Duration::from_secs(202))
            .expect("latest timer generation should emit DurationExpired");
        assert_eq!(exp_ev.reason, UnmuteReason::DurationExpired);
        assert!(!tracker.is_muted(100001));
        assert!(
            tracker
                .record_lift(
                    100001,
                    GroupBanKind::SelfBan,
                    Some(200001),
                    t0 + Duration::from_secs(203)
                )
                .is_none()
        );

        // Overlapping self-ban + whole-group ban only recovers when BOTH are cleared.
        let (_, gen4) = tracker.record_ban(
            100002,
            GroupBanKind::SelfBan,
            Some(200001),
            60,
            t0,
        );
        let (newly_whole, _) = tracker.record_ban(
            100002,
            GroupBanKind::WholeGroupBan,
            Some(200001),
            WHOLE_GROUP_BAN_DURATION_SENTINEL,
            t0 + Duration::from_secs(5),
        );
        assert!(!newly_whole);
        assert!(
            tracker
                .record_self_ban_expired(100002, gen4, t0 + Duration::from_secs(62))
                .is_none()
        );
        assert!(tracker.is_muted(100002));
        let final_ev = tracker
            .record_lift(
                100002,
                GroupBanKind::WholeGroupBan,
                Some(200001),
                t0 + Duration::from_secs(90),
            )
            .expect("lifting remaining whole-group ban should emit recovery event");
        assert_eq!(final_ev.kind, GroupBanKind::WholeGroupBan);
        assert!(!tracker.is_muted(100002));
    }

    #[test]
    fn active_turn_registry_abort_group_turns_cancels_even_sending_reply_and_clears_queue() {
        let reg = Arc::new(ActiveTurnRegistry::new());
        let (tid1, rx1, _bg1, _g1) = reg.register_foreground(
            "shared:group:100001",
            200002,
            "测试群友(200002)".to_string(),
            false,
            None,
            "被打断的群聊问题".to_string(),
            "被打断的群聊问题".to_string(),
            Vec::new(),
            Vec::new(),
            1,
        );
        reg.set_phase("shared:group:100001", tid1, TurnPhase::SendingReply);

        let (_tid_other, rx_other, _bg_other, _g_other) = reg.register_foreground(
            "shared:group:100002",
            200003,
            "其他群友(200003)".to_string(),
            false,
            None,
            "别的群的任务".to_string(),
            "别的群的任务".to_string(),
            Vec::new(),
            Vec::new(),
            1,
        );

        let (_q_tx, q_rx) = watch::channel(false);
        reg.enqueue_or_coalesce_queued(
            "shared:group:100001",
            PendingQueuedBatch {
                sender_id: 200002,
                full_access: false,
                event: None,
                prompt: "排队消息".to_string(),
                is_media_placeholder: false,
                quoted_chain: Vec::new(),
                incoming_img_ids: Vec::new(),
                merged_count: 1,
                recall_key: RecallKey {
                    scope: RecallScope::Group(100001),
                    message_id: 1,
                },
                extra_context: None,
                cancel_rxs: vec![q_rx],
                recall_guards: Vec::new(),
            },
        );
        assert!(reg.has_queued("shared:group:100001"));

        let summary = reg.abort_group_turns(100001);
        assert!(summary.had_active_foreground);
        assert_eq!(
            summary.interrupted_preview.as_deref(),
            Some("被打断的群聊问题")
        );
        assert_eq!(summary.cancelled_queued, 1);
        assert!(is_cancelled(&rx1));
        assert!(!reg.has_queued("shared:group:100001"));
        // Unrelated group must stay untouched.
        assert!(!is_cancelled(&rx_other));
    }

    #[test]
    fn build_group_unmute_prompt_distinguishes_banter_and_normal_modes() {
        let ev = GroupUnmuteEvent {
            group_id: 100001,
            kind: GroupBanKind::SelfBan,
            reason: UnmuteReason::ExplicitLift,
            operator_id: Some(200001),
            muted_duration_secs: 75,
            requested_duration_secs: 300,
            interrupted: Some(GroupMuteInterruptedInfo {
                had_active_foreground: true,
                interrupted_preview: Some("刚才聊到一半的话题".to_string()),
                interrupted_sender: Some("测试群友(200002)".to_string()),
                cancelled_queued: 0,
                cancelled_bursts: 0,
                cancelled_proactive: false,
            }),
        };
        let recent = vec![GroupContextEntry {
            seq: 1,
            message_id: 9001,
            time_secs: 1_700_000_000,
            sender_id: 200001,
            sender_name: "管理员".to_string(),
            reply_hint: None,
            text: "先给你禁言一分钟冷静下".to_string(),
            triggered_by_chat_key: None,
        }];

        let banter_prompt = build_group_unmute_prompt(
            100001,
            "测试群(100001)",
            &ev,
            Some("管理员(200001)"),
            &recent,
            true,
            Some("[串子模式]\n"),
            None,
            None,
            None,
        );
        assert!(banter_prompt.contains("串子模式"));
        assert!(banter_prompt.contains("唉大手，唉捂嘴，唉急了"));
        assert!(banter_prompt.contains("刚才聊到一半的话题"));
        assert!(banter_prompt.contains("1分钟15秒"));
        assert!(banter_prompt.contains("[[noreply]]"));
        assert!(banter_prompt.contains("[reply:"));
        assert!(banter_prompt.contains("禁止跨会话"));
        assert!(!banter_prompt.contains("qqscope"));

        let normal_prompt = build_group_unmute_prompt(
            100001,
            "测试群(100001)",
            &ev,
            Some("管理员(200001)"),
            &recent,
            false,
            None,
            None,
            None,
            None,
        );
        assert!(!normal_prompt.contains("唉大手"));
        assert!(normal_prompt.contains("续上被打断的话题"));
        assert!(normal_prompt.contains("[[noreply]]"));
    }
}
