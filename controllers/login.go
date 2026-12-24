package controllers

import (
	"cc_template/common"
	"cc_template/components"
	"cc_template/models"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/clakeboy/golib/httputils"
	"github.com/clakeboy/golib/utils"
	"github.com/gin-gonic/gin"
	"github.com/wenlng/go-captcha/captcha"
)

// LoginController 登录控制器
type LoginController struct {
	c *gin.Context
}

func NewLoginController(c *gin.Context) *LoginController {
	return &LoginController{c: c}
}

// ActionAuth 验证是否已登录
func (l *LoginController) ActionAuth(args []byte) (*models.AccountData, error) {
	Account, err := components.AuthAccount(l.c)
	if err != nil {
		return nil, err
	}
	Account.Passwd = ""
	return Account, nil
}

// ActionLogin 登录
func (l *LoginController) ActionLogin(args []byte) (*models.AccountData, error) {
	var params struct {
		Username string `json:"Username"`
		Password string `json:"password"`
		CaptKey  string `json:"capt_key"`
	}
	err := json.Unmarshal(args, &params)
	if err != nil {
		return nil, err
	}

	if params.Username == "" {
		return nil, fmt.Errorf("用户名或密码错误")
	}

	chkCapt, err := common.MemCache.Get(params.CaptKey + "_success")
	if err != nil || !chkCapt.(bool) {
		return nil, fmt.Errorf("请先通过人机验证")
	}
	manager := new(models.AccountData)
	model := models.NewAccountModel(nil)
	err = model.One("Name", params.Username, manager)
	if err != nil {
		return nil, fmt.Errorf("用户名或密码错误")
	}
	if utils.EncodeMD5(params.Password) != manager.Passwd {
		return nil, fmt.Errorf("用户或密码错误")
	}
	manager.Passwd = ""

	cookie := l.c.MustGet("cookie").(*httputils.HttpCookie)
	cookie.Set(components.CookieName, strconv.Itoa(manager.Id), 365*24*3600)

	return manager, nil
}

// ActionLogout 退出登录
func (l *LoginController) ActionLogout(args []byte) error {
	cookie := l.c.MustGet("cookie").(*httputils.HttpCookie)
	cookie.Delete(components.CookieName)
	return nil
}

func (l *LoginController) ActionChangePassword(args []byte) error {
	var params struct {
		Id       int    `json:"id"`
		Password string `json:"password"`
	}

	err := json.Unmarshal(args, &params)
	if err != nil {
		return err
	}
	acc, err := components.AuthAccount(l.c)
	if err != nil || (params.Id != 0 && params.Id != acc.Id) {
		return fmt.Errorf("只能修改自己的密码")
	}
	if params.Password == "" {
		return fmt.Errorf("密码不能为空")
	}
	return models.NewAccountModel(nil).UpdateField(acc, "Passwd", utils.EncodeMD5(params.Password))
}

var captchaChars = "123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"

func (l *LoginController) ActionGetCaptchaData(args []byte) (utils.M, error) {
	var params struct {
		Language string `json:"lng"`
	}

	err := json.Unmarshal(args, &params)
	if err != nil {
		return nil, err
	}
	capt := captcha.GetCaptcha()
	if params.Language == "en" {
		capt.SetRangChars(strings.Split(captchaChars, ""))
		capt.SetRangFontSize(captcha.RangeVal{Min: 32, Max: 38})
	} else {
		capt.SetRangChars(*captcha.GetCaptchaDefaultChars())
		capt.SetRangFontSize(captcha.RangeVal{Min: 40, Max: 42})
		capt.SetRangCheckFontSize(captcha.RangeVal{Min: 32, Max: 38})
	}
	dots, b64, tb64, key, err := capt.Generate()
	if err != nil {
		return utils.M{
			"code":    1,
			"message": "GenCaptcha err",
		}, err
	}
	common.MemCache.Set(key, dots, 300)
	//writeCache(dots, key)
	return utils.M{
		"code":         0,
		"image_base64": b64,
		"thumb_base64": tb64,
		"captcha_key":  key,
	}, nil
}

func (l *LoginController) ActionCheckCaptcha(args []byte) (utils.M, error) {
	code := 1
	var params struct {
		Dots string `json:"dots"`
		Key  string `json:"key"`
	}
	err := json.Unmarshal(args, &params)
	if err != nil {
		return nil, err
	}
	dots := params.Dots
	key := params.Key
	if dots == "" || key == "" {
		return utils.M{
			"code":    code,
			"message": "dots or key param is empty",
		}, nil
	}

	cacheData, err := common.MemCache.Get(key)
	if err != nil {
		return utils.M{
			"code":    code,
			"message": "illegal key",
		}, nil
	}
	src := strings.Split(dots, ",")

	dct := cacheData.(map[int]captcha.CharDot)

	chkRet := false
	if (len(dct) * 2) == len(src) {
		for i, dot := range dct {
			j := i * 2
			k := i*2 + 1
			sx, _ := strconv.ParseFloat(fmt.Sprintf("%v", src[j]), 64)
			sy, _ := strconv.ParseFloat(fmt.Sprintf("%v", src[k]), 64)

			// 检测点位置
			// chkRet = captcha.CheckPointDist(int64(sx), int64(sy), int64(dot.Dx), int64(dot.Dy), int64(dot.Width), int64(dot.Height))

			// 校验点的位置,在原有的区域上添加额外边距进行扩张计算区域,不推荐设置过大的padding
			// 例如：文本的宽和高为30，校验范围x为10-40，y为15-45，此时扩充5像素后校验范围宽和高为40，则校验范围x为5-45，位置y为10-50
			chkRet = captcha.CheckPointDistWithPadding(int64(sx), int64(sy), int64(dot.Dx), int64(dot.Dy), int64(dot.Width), int64(dot.Height), 5)
			if !chkRet {
				break
			}
		}
	}

	if chkRet {
		// 通过校验
		common.MemCache.Delete(key)
		common.MemCache.Set(key+"_success", true, 60)
		code = 0
	}

	return utils.M{
		"code": code,
	}, nil
}

// 获取用户菜单
func (l *LoginController) ActionAuthMenu() ([]*models.MenuData, error) {
	group, err := manageGroup(l.c)
	if err != nil {
		return nil, err
	}
	return l.groupMenu(group)
}

// 按组编号隔离菜单缓存，空菜单不返回其他组的页面。
func (l *LoginController) groupMenu(group *models.GroupData) ([]*models.MenuData, error) {
	if len(group.MenuList) == 0 && group.Id != models.AdminGroupID {
		return []*models.MenuData{}, nil
	}
	key := "grp_" + strconv.Itoa(group.Id)
	var list []*models.MenuData
	menuObj, err := common.MemCache.Get(key)
	if err != nil {
		menuModel := models.NewMenuModel(nil)
		list, err = menuModel.GetByParentId(0, group.MenuList)
		if err != nil {
			return nil, fmt.Errorf("无法取得主列表，%v", err)
		}
		for _, v := range list {
			v.Children, _ = menuModel.GetByParentId(v.Id, group.MenuList)
		}
		common.MemCache.Set(key, list, -1)
	} else {
		list = menuObj.([]*models.MenuData)
	}

	return list, nil
}
