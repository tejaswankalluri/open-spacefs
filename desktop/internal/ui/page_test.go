package ui

import (
	"testing"
	"time"
)

const manySpaces = `{"mounts":[
 {"space":"photos","alive":true,"mountpoint":"/home/me/OpenSpaceFS/photos","status":{"online":true,"pending":0}},
 {"space":"documents","alive":true,"mountpoint":"/home/me/OpenSpaceFS/documents","status":{"online":true,"pending":14}},
 {"space":"notes","alive":true,"mountpoint":"/home/me/OpenSpaceFS/notes","status":{"online":true,"pending":1,"needs_you":[{"code":"cannot-upload","text":"A change of \"Plan.odt\" cannot be uploaded. It is kept on this computer.","next":"Keep a copy of the file somewhere else. Mounting the drive again tries it once more."}]}},
 {"space":"videos","alive":true,"mountpoint":"/home/me/OpenSpaceFS/videos","status":{"online":false,"pending":3}}]}`

const manySizes = `{"spaces":["archive-2024","documents","music","notes","photos","videos"],"sizes":{
 "archive-2024":{"bytes":3120000000,"objects":900},"documents":{"bytes":412000000,"objects":100},"music":{"bytes":0,"objects":3},
 "notes":{"bytes":81200,"objects":4},"photos":{"bytes":18400000000,"objects":5000},"videos":{"bytes":52300000000,"objects":9000}}}`

func TestPageList(t *testing.T) {
	f := newFake(t)
	f.says("status", manySpaces)
	f.says("spaces list", manySizes)
	f.put("mount -- music", reply{Out: []byte(`{}`), Wait: 3 * time.Second})
	_, url := serve(t, f)
	p := newBrowser(t).tab(url, 1000, 700)
	p.has("6 spaces take 74 GB in the bucket")
	p.click("#hint-read")
	p.until(`document.getElementById("hint").hidden`)
	p.click(`[data-state=unmounted]:nth-child(3) .does button:not([hidden])`)
	p.has("Mounting")
	p.picture("list")
	if len(p.logs) > 0 {
		t.Errorf("the page complains: %s", p.logs)
	}
}

func TestPageEmpty(t *testing.T) {
	f := newFake(t)
	_, url := serve(t, f)
	p := newBrowser(t).tab(url, 1000, 700)
	p.has("No spaces yet")
	p.picture("empty")
}

func TestPageSetup(t *testing.T) {
	f := newFake(t)
	f.says("config get", `{"storage.endpoint":"","storage.secret_access_key":""}`)
	f.fails("spaces list", "not-configured", "ospacefs does not know your bucket and its access key yet.", "Enter them with: ospacefs setup")
	f.fails("setup --stdin", "check-key", "The values are saved, but the check has failed. The access key is refused: it or the secret is wrong, or it is not allowed to use this bucket.", "Correct the values, or check the internet connection.")
	_, url := serve(t, f)
	p := newBrowser(t).tab(url, 1000, 700)
	p.has("Connect your bucket")
	p.until(`document.activeElement.id === "account"`)
	p.picture("setup")
	p.write("0123456789abcdef0123456789abcdef")
	p.click("#bucket-name")
	p.write("my-files")
	p.click("#key")
	p.write("AKID")
	p.click("#secret")
	p.write("hush-hush")
	p.click("#save")
	p.has("The access key is refused")
	p.picture("setup-error")
}
