---
layout: home
hero:
  name: EventFlow
  text: Event-Sourced Workflow Orchestration
  tagline: Durable workflows on PostgreSQL. No Kafka. No Temporal. Just Postgres.
  actions:
    - theme: brand
      text: Get Started
      link: /guide/introduction
    - theme: alt
      text: View on GitHub
      link: https://github.com/yohannesHL/eventflow

features:
  - icon: 📝
    title: Event Sourcing
    details: All workflow changes are append-only events. State is always derived by replaying events through a pure reducer.
  - icon: 🔄
    title: Durable Execution
    details: Workflows survive crashes and restarts. Pick up exactly where you left off with deterministic replay.
  - icon: 🤖
    title: AI-Agent Friendly
    details: Designed for autonomous agent orchestration. Agents emit events, consume state, and coordinate through workflows.
  - icon: 🧪
    title: Test-First
    details: In-memory store, given/when/then harness, replay verification, and time travel debugging out of the box.
  - icon: 🐘
    title: Just PostgreSQL
    details: Single Postgres instance is your event store, state persistence, and orchestration backbone. No external queues.
  - icon: 🔌
    title: Composable Packages
    details: 11 focused packages. Use what you need. Every piece is independently useful and well-typed.
---
