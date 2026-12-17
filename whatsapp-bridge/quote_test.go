package main

import (
	"os"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
)

func testStore(t *testing.T) *MessageStore {
	t.Helper()
	dir := t.TempDir()
	orig, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chdir(orig) })
	store, err := NewMessageStore()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	return store
}

func TestBuildQuotedContextDM(t *testing.T) {
	store := testStore(t)
	chat := types.NewJID("972501234567", types.DefaultUserServer)
	if err := store.StoreChat(chat.String(), "Ofek", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := store.StoreMessage("MSG1", chat.String(), "972501234567", "https://example.com/product", time.Now(), false, "", "", "", nil, nil, nil, 0); err != nil {
		t.Fatal(err)
	}
	ctx, err := buildQuotedContext(store, chat, "MSG1", "", "972500000000@s.whatsapp.net")
	if err != nil {
		t.Fatal(err)
	}
	if ctx.GetStanzaID() != "MSG1" || ctx.GetParticipant() != chat.String() {
		t.Fatalf("unexpected stanza/participant: %q %q", ctx.GetStanzaID(), ctx.GetParticipant())
	}
	if ctx.GetQuotedMessage().GetConversation() != "https://example.com/product" {
		t.Fatalf("unexpected quoted content: %q", ctx.GetQuotedMessage().GetConversation())
	}
}

func TestBuildQuotedContextGroupAndOwn(t *testing.T) {
	store := testStore(t)
	group := types.NewJID("120363000000000000", types.GroupServer)
	if err := store.StoreChat(group.String(), "Group", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := store.StoreMessage("G1", group.String(), "972501111111", "hello", time.Now(), false, "", "", "", nil, nil, nil, 0); err != nil {
		t.Fatal(err)
	}
	if err := store.StoreMessage("G2", group.String(), "972500000000", "mine", time.Now(), true, "", "", "", nil, nil, nil, 0); err != nil {
		t.Fatal(err)
	}
	ctx, err := buildQuotedContext(store, group, "G1", "", "972500000000@s.whatsapp.net")
	if err != nil {
		t.Fatal(err)
	}
	if ctx.GetParticipant() != "972501111111@s.whatsapp.net" {
		t.Fatalf("group participant = %q", ctx.GetParticipant())
	}
	ctx, err = buildQuotedContext(store, group, "G2", "", "972500000000@s.whatsapp.net")
	if err != nil {
		t.Fatal(err)
	}
	if ctx.GetParticipant() != "972500000000@s.whatsapp.net" {
		t.Fatalf("own participant = %q", ctx.GetParticipant())
	}
}

func TestBuildQuotedContextMissing(t *testing.T) {
	store := testStore(t)
	chat := types.NewJID("972501234567", types.DefaultUserServer)
	if _, err := buildQuotedContext(store, chat, "NOPE", "", "972500000000@s.whatsapp.net"); err == nil {
		t.Fatal("expected error for missing quoted message")
	}
}
