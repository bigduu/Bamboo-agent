//! Business services for the Bamboo server
//!
//! This module provides service layer components that handle business logic
//! for various server operations, including model mapping and skill management.

pub mod frontend_package;
pub mod gemini_model_mapping_service;
pub mod gold_auto_answer;
pub(crate) mod model_mapping;
pub(crate) mod named_agent_catalog;
pub mod skill_service;
