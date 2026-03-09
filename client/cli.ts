#!/usr/bin/env node
/**
 * Solana Job Queue — CLI Client
 * Usage: npx ts-node client/cli.ts <command> [args]
 */

import * as anchor from "@coral-xyz/anchor";
import { readFileSync } from "fs";
import * as path from "path";

// ─── Constants ───────────────────────────────────────────────────────────────
const MAX_STR = 32;
const MAX_PAYLOAD = 128;
const STATUS_MAP: Record<number, string> = {
  255: "Empty",
  0: "Pending",
  1: "Processing",
  2: "Completed",
  3: "Dead",
};

// ─── Helpers ─────────────────────────────────────────────────────────────────
function toBytes(s: string, len: number): number[] {
  const buf = Buffer.alloc(len, 0);
  Buffer.from(s.slice(0, len)).copy(buf);
  return Array.from(buf);
}

function fromBytes(arr: number[] | Uint8Array): string {
  return Buffer.from(arr).toString("utf8").replace(/\0+$/, "");
}

function getProvider(): anchor.AnchorProvider {
  const connection = new anchor.web3.Connection(
    process.env.SOLANA_RPC ?? "https://api.devnet.solana.com",
    "confirmed"
  );
  const keypairPath =
    process.env.KEYPAIR_PATH ??
    path.join(process.env.HOME!, ".config/solana/id.json");
  const keypair = anchor.web3.Keypair.fromSecretKey(
    Buffer.from(JSON.parse(readFileSync(keypairPath, "utf8")))
  );
  const wallet = new anchor.Wallet(keypair);
  return new anchor.AnchorProvider(connection, wallet, {
    commitment: "confirmed",
  });
}

async function getProgram(provider: anchor.AnchorProvider) {
  const idlPath = path.join(__dirname, "../target/idl/solana_job_queue.json");
  const idl = JSON.parse(readFileSync(idlPath, "utf8"));
  return new anchor.Program(idl, provider);
}

function deriveQueuePda(
  authority: anchor.web3.PublicKey,
  name: string,
  programId: anchor.web3.PublicKey
): anchor.web3.PublicKey {
  const [pda] = anchor.web3.PublicKey.findProgramAddressSync(
    [Buffer.from("queue"), authority.toBuffer(), Buffer.from(toBytes(name, MAX_STR))],
    programId
  );
  return pda;
}

function explorerUrl(tx: string): string {
  return `https://explorer.solana.com/tx/${tx}?cluster=devnet`;
}

// ─── Commands ────────────────────────────────────────────────────────────────

async function cmdInit(name: string, workerPubkey: string) {
  const provider = getProvider();
  anchor.setProvider(provider);
  const program = await getProgram(provider);
  const worker = new anchor.web3.PublicKey(workerPubkey);
  const queuePda = deriveQueuePda(provider.wallet.publicKey, name, program.programId);

  const tx = await program.methods
    .initializeQueue(toBytes(name, MAX_STR), worker)
    .accounts({ authority: provider.wallet.publicKey })
    .rpc();

  console.log(`✅ Queue created!`);
  console.log(`   PDA   : ${queuePda.toBase58()}`);
  console.log(`   Name  : ${name}`);
  console.log(`   Worker: ${workerPubkey}`);
  console.log(`   TX    : ${explorerUrl(tx)}`);
}

async function cmdEnqueue(queuePubkey: string, jobType: string, payloadJson: string, priority: number) {
  const provider = getProvider();
  anchor.setProvider(provider);
  const program = await getProgram(provider);
  const queue = new anchor.web3.PublicKey(queuePubkey);

  const tx = await program.methods
    .enqueue(toBytes(jobType, MAX_STR), toBytes(payloadJson, MAX_PAYLOAD), priority)
    .accounts({ queue, authority: provider.wallet.publicKey })
    .rpc();

  console.log(`✅ Job enqueued!  Type: ${jobType}  Priority: ${priority}/10`);
  console.log(`   TX: ${explorerUrl(tx)}`);
}

async function cmdDequeue(queuePubkey: string) {
  const provider = getProvider();
  anchor.setProvider(provider);
  const program = await getProgram(provider);
  const queue = new anchor.web3.PublicKey(queuePubkey);
  const w = (provider.wallet as anchor.Wallet).payer;

  const tx = await program.methods
    .dequeue()
    .accounts({ queue, worker: w.publicKey })
    .signers([w])
    .rpc();

  const state = await (program.account as any).queueState.fetch(queue);
  const proc = state.jobs.find((j: any) => j.status === 1);
  console.log(`✅ Job dequeued!  ID: ${proc?.id?.toNumber() ?? "?"}  Type: ${proc ? fromBytes(proc.jobType) : "?"}`);
  console.log(`   TX: ${explorerUrl(tx)}`);
}

async function cmdComplete(queuePubkey: string, jobId: number) {
  const provider = getProvider();
  anchor.setProvider(provider);
  const program = await getProgram(provider);
  const queue = new anchor.web3.PublicKey(queuePubkey);
  const w = (provider.wallet as anchor.Wallet).payer;

  const tx = await program.methods
    .completeJob(new anchor.BN(jobId))
    .accounts({ queue, worker: w.publicKey })
    .signers([w])
    .rpc();

  console.log(`✅ Job ${jobId} completed!`);
  console.log(`   TX: ${explorerUrl(tx)}`);
}

async function cmdFail(queuePubkey: string, jobId: number, error: string) {
  const provider = getProvider();
  anchor.setProvider(provider);
  const program = await getProgram(provider);
  const queue = new anchor.web3.PublicKey(queuePubkey);
  const w = (provider.wallet as anchor.Wallet).payer;

  const tx = await program.methods
    .failJob(new anchor.BN(jobId), toBytes(error, MAX_STR))
    .accounts({ queue, worker: w.publicKey })
    .signers([w])
    .rpc();

  console.log(`⚠️  Job ${jobId} failed → retry or dead-letter`);
  console.log(`   TX: ${explorerUrl(tx)}`);
}

async function cmdStatus(queuePubkey: string) {
  const provider = getProvider();
  anchor.setProvider(provider);
  const program = await getProgram(provider);
  const queue = new anchor.web3.PublicKey(queuePubkey);

  const state = await (program.account as any).queueState.fetch(queue);
  const name = fromBytes(state.name);
  const paused = state.paused === 1;

  console.log(`\n📋 Queue: ${name} (${queue.toBase58()})${paused ? " ⏸ PAUSED" : ""}`);
  console.log(`   Authority : ${state.authority.toBase58()}`);
  console.log(`   Worker    : ${state.worker.toBase58()}`);
  console.log(`   Active    : ${state.count} / 16`);
  console.log(`   Enqueued  : ${state.totalEnqueued}  Completed: ${state.totalCompleted}  Failed: ${state.totalFailed}`);

  // Scan all 16 slots (slot-based buffer, no head pointer)
  const active: string[] = [];
  const dead: string[] = [];
  for (let i = 0; i < 16; i++) {
    const j = state.jobs[i];
    const s = j.status;
    if (s === 255) continue; // Empty
    const type = fromBytes(j.jobType);
    const line = `   [${i}] ID=${j.id} type="${type}" pri=${j.priority} status=${STATUS_MAP[s] ?? s} retries=${j.retries}`;
    if (s === 3) dead.push(line);
    else active.push(line);
  }

  if (active.length > 0) {
    console.log(`\n   Active jobs:`);
    active.forEach((l) => console.log(l));
  }
  if (dead.length > 0) {
    console.log(`\n   Dead-letter jobs:`);
    dead.forEach((l) => console.log(l));
  }
  if (active.length === 0 && dead.length === 0) {
    console.log(`\n   (empty)`);
  }
  console.log("");
}

async function cmdPause(queuePubkey: string, paused: boolean) {
  const provider = getProvider();
  anchor.setProvider(provider);
  const program = await getProgram(provider);
  const queue = new anchor.web3.PublicKey(queuePubkey);

  const tx = await program.methods
    .setPaused(paused)
    .accounts({ queue, authority: provider.wallet.publicKey })
    .rpc();

  console.log(`✅ Queue ${paused ? "paused ⏸" : "unpaused ▶"}`);
  console.log(`   TX: ${explorerUrl(tx)}`);
}

async function cmdRequeueStale(queuePubkey: string) {
  const provider = getProvider();
  anchor.setProvider(provider);
  const program = await getProgram(provider);
  const queue = new anchor.web3.PublicKey(queuePubkey);

  const tx = await program.methods
    .requeueStale()
    .accounts({ queue })
    .rpc();

  console.log(`✅ Stale jobs requeued (if any)`);
  console.log(`   TX: ${explorerUrl(tx)}`);
}

async function cmdPurgeDead(queuePubkey: string) {
  const provider = getProvider();
  anchor.setProvider(provider);
  const program = await getProgram(provider);
  const queue = new anchor.web3.PublicKey(queuePubkey);

  const tx = await program.methods
    .purgeDead()
    .accounts({ queue, authority: provider.wallet.publicKey })
    .rpc();

  console.log(`✅ Dead-letter jobs purged`);
  console.log(`   TX: ${explorerUrl(tx)}`);
}

async function cmdClose(queuePubkey: string) {
  const provider = getProvider();
  anchor.setProvider(provider);
  const program = await getProgram(provider);
  const queue = new anchor.web3.PublicKey(queuePubkey);

  const tx = await program.methods
    .closeQueue()
    .accounts({ queue, authority: provider.wallet.publicKey })
    .rpc();

  console.log(`✅ Queue closed, rent recovered`);
  console.log(`   TX: ${explorerUrl(tx)}`);
}

async function cmdUpdateWorker(queuePubkey: string, newWorker: string) {
  const provider = getProvider();
  anchor.setProvider(provider);
  const program = await getProgram(provider);
  const queue = new anchor.web3.PublicKey(queuePubkey);

  const tx = await program.methods
    .updateWorker(new anchor.web3.PublicKey(newWorker))
    .accounts({ queue, authority: provider.wallet.publicKey })
    .rpc();

  console.log(`✅ Worker updated to ${newWorker}`);
  console.log(`   TX: ${explorerUrl(tx)}`);
}

// ─── Main ────────────────────────────────────────────────────────────────────

const HELP = `
Solana Job Queue CLI
====================
Usage: npx ts-node client/cli.ts <command> [args]

Queue lifecycle:
  init <name> <worker-pubkey>           Create a new queue
  close <queue-pda>                     Close queue, recover rent (must be empty)

Job operations:
  enqueue <queue-pda> <type> <json> <priority>   Add a job (priority 0-10)
  dequeue <queue-pda>                             Claim highest-priority job
  complete <queue-pda> <job-id>                   Mark job done
  fail <queue-pda> <job-id> <error>               Fail → retry or dead-letter

Admin:
  status <queue-pda>                    Show queue state + all jobs
  pause <queue-pda>                     Pause the queue
  unpause <queue-pda>                   Unpause the queue
  purge-dead <queue-pda>                Free dead-letter slots
  requeue-stale <queue-pda>             Requeue stuck jobs (>5min)
  update-worker <queue-pda> <pubkey>    Reassign worker key

Environment:
  SOLANA_RPC     RPC endpoint (default: devnet)
  KEYPAIR_PATH   Path to Solana keypair JSON
`;

async function main() {
  const [, , cmd, ...args] = process.argv;

  switch (cmd) {
    case "init":          await cmdInit(args[0], args[1]); break;
    case "enqueue":       await cmdEnqueue(args[0], args[1], args[2], parseInt(args[3] ?? "5")); break;
    case "dequeue":       await cmdDequeue(args[0]); break;
    case "complete":      await cmdComplete(args[0], parseInt(args[1])); break;
    case "fail":          await cmdFail(args[0], parseInt(args[1]), args[2] ?? "error"); break;
    case "status":        await cmdStatus(args[0]); break;
    case "pause":         await cmdPause(args[0], true); break;
    case "unpause":       await cmdPause(args[0], false); break;
    case "purge-dead":    await cmdPurgeDead(args[0]); break;
    case "requeue-stale": await cmdRequeueStale(args[0]); break;
    case "close":         await cmdClose(args[0]); break;
    case "update-worker": await cmdUpdateWorker(args[0], args[1]); break;
    default:              console.log(HELP);
  }
}

main().catch((e) => {
  console.error("Error:", e.message);
  process.exit(1);
});
