package router

import (
	"cc_template/common"
	"cc_template/components"
	"cc_template/models"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	lib "github.com/clakeboy/golib/components"
	"github.com/clakeboy/golib/httputils"
	"github.com/clakeboy/storm-rev/v2"
	"github.com/stretchr/testify/require"
)

// 使用临时库和真实登录 Cookie 验证两条路由的权限与变更生效时间。
func TestGroupPermissions(t *testing.T) {
	db, err := storm.Open(t.TempDir() + "/permissions.db")
	require.NoError(t, err)
	oldDB, oldCache := common.BDB, common.MemCache
	common.BDB, common.MemCache = db, lib.NewMemCache()
	t.Cleanup(func() { common.BDB, common.MemCache = oldDB, oldCache; _ = db.Close() })
	server := NewHttpServer("", true, false, false).server
	groups := models.NewGroupModel(nil)
	require.NoError(t, groups.Save(&models.GroupData{Name: "admin", MenuList: []int{1}}))
	require.NoError(t, groups.Save(&models.GroupData{Name: "reader"}))
	require.NoError(t, groups.Save(&models.GroupData{Name: "editor", Actions: []string{"acc/save", "def/index"}}))
	require.NoError(t, models.NewMenuModel(nil).Save(&models.MenuData{Name: "accounts", Link: "/account/list"}))
	for i, group := range []int{1, 2, 2, 99} {
		manage := 1
		if i == 2 {
			manage = 0
		}
		require.NoError(t, models.NewAccountModel(nil).Save(&models.AccountData{Name: strconv.Itoa(i), Manage: manage, GroupId: group, Passwd: "private_hash"}))
	}
	call := func(id int, path, body string, status int) string {
		t.Helper()
		method := "POST"
		if strings.HasPrefix(path, "/front/") {
			method = "GET"
		}
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if id != 0 {
			w := httptest.NewRecorder()
			httputils.NewHttpCookie(req, w, nil).Set(components.CookieName, strconv.Itoa(id), 60)
			req.AddCookie(w.Result().Cookies()[0])
		}
		w := httptest.NewRecorder()
		server.ServeHTTP(w, req)
		require.Equal(t, status, w.Code, w.Body.String())
		return w.Body.String()
	}
	require.Contains(t, call(0, "/serv/setup/is", "{}", 200), `"status":true`)
	for _, id := range []int{0, 2, 3, 4} {
		call(id, "/serv/acc/query", "{}", 403)
		call(id, "/front/bolt/download_backup", "", 403)
	}
	require.Contains(t, call(1, "/serv/group/save", `{"data":{"id":2,"name":"reader","menu_list":[1],"actions":["acc/query","group/*","bolt/re_index"],"features":["group.edit"]}}`, 200), `"status":true`)
	access := call(2, "/serv/login/access", "{}", 200)
	require.Contains(t, access, "/account/list")
	require.Contains(t, access, "group.edit")
	require.Contains(t, access, "download_backup")
	result := call(2, "/serv/acc/query", `{"page":1,"number":10}`, 200)
	require.Contains(t, result, `"status":true`)
	require.NotContains(t, result, "private_hash")
	call(3, "/serv/acc/query", "{}", 403)
	call(2, "/serv/acc/save", "{}", 403)
	call(2, "/serv/acc/Save", "{}", 403)
	call(2, "/front/bolt/download_backup", "", 403)
	require.Contains(t, call(2, "/serv/group/find", `{"id":2}`, 200), `"status":true`)
	require.Contains(t, call(2, "/serv/group/save", `{"data":{"id":2,"name":"reader","actions":["acc/*"]}}`, 200), `"status":false`)
	require.Contains(t, call(2, "/serv/login/change_password", `{"id":1,"password":"changed"}`, 200), `"status":false`)
	require.Contains(t, call(1, "/serv/group/save", `{"data":{"id":2,"name":"reader","actions":[]}}`, 200), `"status":true`)
	call(2, "/serv/acc/query", "{}", 403)
	require.NotContains(t, call(2, "/serv/login/access", "{}", 200), "/account/list")

	// 换组后使用新组权限，不能将自己移入管理员组或修改管理员密码。
	require.Contains(t, call(1, "/serv/acc/save", `{"data":{"id":2,"name":"1","manage":1,"group_id":3}}`, 200), `"status":true`)
	call(2, "/front/def/index", "", 200)
	call(2, "/serv/acc/query", "{}", 403)
	require.Contains(t, call(2, "/serv/acc/save", `{"data":{"id":2,"name":"1","manage":1,"group_id":1}}`, 200), `"status":false`)
	require.Contains(t, call(2, "/serv/acc/save", `{"data":{"id":1,"name":"0","manage":1,"group_id":3,"passwd":"changed"}}`, 200), `"status":false`)
	require.Contains(t, call(1, "/serv/acc/save", `{"data":{"id":2,"name":"1","manage":0,"group_id":3}}`, 200), `"status":true`)
	call(2, "/front/def/index", "", 403)
}
