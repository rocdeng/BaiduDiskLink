package store

import "testing"

func TestDeletePathHandlesMultibytePaths(t *testing.T) {
	st := openMemoryStore(t)
	for _, entry := range []Entry{
		{FSID: "1", Parent: "0", Path: "/洛奇/洛奇1（旧名）", Name: "洛奇1（旧名）", IsDir: true},
		{FSID: "2", Parent: "1", Path: "/洛奇/洛奇1（旧名）/a.mkv", Name: "a.mkv"},
	} {
		if err := st.UpsertEntry(entry); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.DeletePath("/洛奇/洛奇1（旧名）"); err != nil {
		t.Fatal(err)
	}
	if got, _ := st.GetByPath("/洛奇/洛奇1（旧名）/a.mkv"); got != nil {
		t.Fatal("子项没有被删除：substr 按字符截取，不能传字节长度")
	}
}

func TestReplaceChildrenRemovesSubtreeWithMultibytePaths(t *testing.T) {
	st := openMemoryStore(t)
	for _, entry := range []Entry{
		{FSID: "1", Parent: "0", Path: "/洛奇1（旧名）", Name: "洛奇1（旧名）", IsDir: true},
		{FSID: "9", Parent: "1", Path: "/洛奇1（旧名）/a.mkv", Name: "a.mkv"},
	} {
		if err := st.UpsertEntry(entry); err != nil {
			t.Fatal(err)
		}
	}
	// 同一个 fsid 改名：路径变了，旧路径下的子行必须被清理。
	if err := st.ReplaceChildren("0", []Entry{{FSID: "1", Parent: "0", Path: "/洛奇1", Name: "洛奇1", IsDir: true}}); err != nil {
		t.Fatal(err)
	}
	if got, _ := st.GetByPath("/洛奇1（旧名）/a.mkv"); got != nil {
		t.Fatal("改名后旧路径下的孤儿行没有被清理")
	}
}
