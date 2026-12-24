//! Łącznik komórki (FW-182, FW-338): program usługi woła inne usługi tylko przez niego, a łącznik
//! przepuszcza wywołania z listy połączeń zatwierdzonej przy wdrożeniu i podpisuje je kluczem usługi.
//! Program nie dostaje klucza podpisu. Łącznik jest tylko w komórce usługi z niepustą listą.
//!
//! Dwa gniazda uniksowe, każde z jednym uprawnionym użytkownikiem po drugiej stronie ([`socket`]):
//!
//! - z `keys.sock` łącznik bierze klucze i listę ([`link`], [`part`]); podaje je kontener komórki;
//! - na `connector.sock` przyjmuje wywołania programu ([`calls`]).
//!
//! Klucze są tylko w pamięci. Znikają po terminie dostawy, z końcem łącza i gdy komórka je odwoła
//! ([`held`]).
//!
//! Ta wersja przyjmuje klucze i odmawia wywołań w kolejności, którą zna program; samych wywołań jeszcze
//! nie wysyła.

pub mod calls;
pub mod held;
pub mod link;
pub mod part;
pub mod socket;
