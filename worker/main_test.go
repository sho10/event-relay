package main
import "testing"
func TestSign(t *testing.T){if sign("secret","body","1")==sign("secret","body","2"){t.Fatal("timestamp must affect signature")};if len(sign("secret","body","1"))!=64{t.Fatal("expected SHA256 hex")}}
func TestDelay(t *testing.T){for i:=1;i<6;i++{if delay(i).Seconds()<float64(int(1)<<i){t.Fatal("backoff too short")}}}
