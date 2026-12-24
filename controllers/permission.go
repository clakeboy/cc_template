package controllers

import (
	"cc_template/components"
	"cc_template/models"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"

	"github.com/clakeboy/golib/utils"
	"github.com/gin-gonic/gin"
)

// 登录、验证码和首次安装保留原有校验，个人操作只针对当前登录账号。
var sessionActions = map[string]bool{
	"login/login": true, "login/logout": true, "login/auth": true,
	"login/get_captcha_data": true, "login/check_captcha": true,
	"login/auth_menu": true, "login/access": true, "login/change_password": true,
	"setup/is": true, "setup/init": true,
}

var getActions = map[string]bool{}
var actionCatalog = buildCatalog()

// 从控制器提取可授权的方法，使用与路由一致的下划线名称。
func buildCatalog() map[string][]string {
	catalog := map[string][]string{}
	for name, controller := range map[string]any{
		"acc": (*AccountController)(nil), "group": (*GroupController)(nil),
		"menu": (*MenuController)(nil), "bolt": (*BoltdbManageController)(nil),
		"def": (*DefaultController)(nil), "login": (*LoginController)(nil), "setup": (*SetupController)(nil),
	} {
		t := reflect.TypeOf(controller)
		for i := 0; i < t.NumMethod(); i++ {
			method, ok := strings.CutPrefix(t.Method(i).Name, "Action")
			if !ok {
				continue
			}
			action := strings.TrimPrefix(utils.Hump2Under(method), "_")
			if t.Method(i).Type.NumIn() == 1 && t.Method(i).Type.NumOut() == 0 {
				getActions[name+"/"+action] = true
			}
			if !sessionActions[name+"/"+action] {
				catalog[name] = append(catalog[name], action)
			}
		}
	}
	return catalog
}

// 仅允许目录中的完整方法名或整组控制器授权。
func validAction(key string) bool {
	name, action, ok := strings.Cut(key, "/")
	methods, exists := actionCatalog[name]
	return ok && exists && (action == "*" || slices.Contains(methods, action))
}

// 获取后台账号所属的用户组，缺失时拒绝访问。
func manageGroup(c *gin.Context) (*models.GroupData, error) {
	acc, err := components.AuthAccount(c)
	if err != nil || acc.Manage != 1 || acc.GroupId <= 0 {
		return nil, fmt.Errorf("无后台访问权限")
	}
	return models.NewGroupModel(nil).GetById(acc.GroupId)
}

// 在创建控制器之前统一校验 POST 和 GET 请求。
func RequirePermission(c *gin.Context) {
	key := c.Param("controller") + "/" + c.Param("action")
	if c.Request.Method == http.MethodGet && !getActions[key] {
		c.AbortWithStatusJSON(http.StatusMethodNotAllowed, utils.ApiResult(false, "该接口不支持 GET 请求", nil))
		return
	}
	if sessionActions[key] {
		return
	}
	group, err := manageGroup(c)
	if err != nil || !validAction(key) || strings.HasSuffix(key, "/*") || !group.Allows(key) {
		c.AbortWithStatusJSON(http.StatusForbidden, utils.ApiResult(false, "没有操作权限", nil))
		return
	}
	c.Set("manageGroup", group)
}

// 仅允许管理权限范围内的用户组，避免通过修改账号或组获得额外权限。
func checkScope(c *gin.Context, target *models.GroupData) error {
	actor := c.MustGet("manageGroup").(*models.GroupData)
	if actor.Id == models.AdminGroupID {
		return nil
	}
	denied := fmt.Errorf("不能管理权限超出当前用户组的账号或分组")
	if target.Id == models.AdminGroupID {
		return denied
	}
	for _, key := range target.Actions {
		if !actor.Allows(key) {
			return denied
		}
	}
	for _, key := range target.Features {
		if !slices.Contains(actor.Features, key) {
			return denied
		}
	}
	for _, id := range target.MenuList {
		if !slices.Contains(actor.MenuList, id) {
			return denied
		}
	}
	return nil
}

// 返回当前用户组的页面功能、接口权限和可配置的方法目录。
func (l *LoginController) ActionAccess() (utils.M, error) {
	group, err := manageGroup(l.c)
	if err != nil {
		return nil, err
	}
	menu, err := l.groupMenu(group)
	if err != nil {
		return nil, err
	}
	return utils.M{"admin": group.Id == models.AdminGroupID, "actions": group.Actions, "features": group.Features, "catalog": actionCatalog, "menu": menu}, nil
}
