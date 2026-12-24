package controllers

import (
	"cc_template/models"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/clakeboy/golib/utils"
	"github.com/gin-gonic/gin"
)

// AccountController 管理人员控制器
type AccountController struct {
	c *gin.Context
}

func NewAccountController(c *gin.Context) *AccountController {
	Account := AuthAccountLogin(c)
	if Account == nil || Account.Manage != 1 {
		c.Redirect(http.StatusFound, "/404")
		return nil
	}
	return &AccountController{c: c}
}

// ActionQuery 查询
func (m *AccountController) ActionQuery(args []byte) (*models.QueryResult[models.AccountData], error) {
	var params struct {
		Query  []*Condition `json:"query"`
		Page   int          `json:"page"`
		Number int          `json:"number"`
	}

	err := json.Unmarshal(args, &params)
	if err != nil {
		return nil, err
	}
	where := ExplainQueryCondition(params.Query, new(models.AccountData))
	model := models.NewAccountModel(nil)
	res, err := model.Query(params.Page, params.Number, where...)
	if err != nil {
		return nil, err
	}

	for _, account := range res.List {
		account.Passwd = ""
	}
	return res, nil
}

// 重建索引
func (m *AccountController) ActionReindex() error {
	return models.NewAccountModel(nil).ReIndex(new(models.AccountData))
}

// 校验账号原分组和目标分组，防止越权重置密码或调整分组。
func (m *AccountController) accountGroup(id int) (*models.GroupData, error) {
	group, err := models.NewGroupModel(nil).GetById(id)
	if err != nil {
		return nil, fmt.Errorf("用户组不存在")
	}
	return group, checkScope(m.c, group)
}

// ActionSave 保存
func (m *AccountController) ActionSave(args []byte) error {
	var params struct {
		Data *models.AccountData `json:"data"`
	}

	err := json.Unmarshal(args, &params)
	if err != nil {
		return err
	}

	saveData := params.Data
	if saveData == nil {
		return fmt.Errorf("缺少用户信息")
	}
	group, err := m.accountGroup(saveData.GroupId)
	if err != nil {
		return err
	}
	saveData.GroupName = group.Name

	model := models.NewAccountModel(nil)

	if saveData.Id == 0 {
		saveData.CreatedDate = time.Now().Unix()
		saveData.Passwd = utils.EncodeMD5(saveData.Passwd)
		return model.Save(saveData)
	}

	orgData, err := model.GetById(saveData.Id)
	if err != nil {
		return err
	}

	if _, err = m.accountGroup(orgData.GroupId); err != nil && m.c.MustGet("manageGroup").(*models.GroupData).Id != models.AdminGroupID {
		return err
	}
	if orgData.Id == 1 && (group.Id != models.AdminGroupID || saveData.Manage != 1) {
		return fmt.Errorf("不能取消初始管理员权限")
	}
	orgData.Name = saveData.Name
	orgData.Manage = saveData.Manage
	orgData.GroupId = saveData.GroupId
	orgData.GroupName = saveData.GroupName
	if saveData.Passwd != "" {
		orgData.Passwd = utils.EncodeMD5(saveData.Passwd)
	}
	orgData.ModifiedDate = time.Now().Unix()
	return model.Save(orgData)
}

// ActionFind 查找用户
func (m *AccountController) ActionFind(args []byte) (*models.AccountData, error) {
	var params struct {
		Id int `json:"id"`
	}

	err := json.Unmarshal(args, &params)
	if err != nil {
		return nil, err
	}

	model := models.NewAccountModel(nil)
	data, err := model.GetById(params.Id)
	if err != nil {
		return nil, err
	}
	data.Passwd = ""
	return data, err
}

// ActionDelete 删除
func (m *AccountController) ActionDelete(args []byte) error {
	var params struct {
		Id int `json:"id"`
	}

	err := json.Unmarshal(args, &params)
	if err != nil {
		return err
	}

	model := models.NewAccountModel(nil)
	if params.Id == 1 {
		return fmt.Errorf("不能删除初始管理员")
	}
	account, err := model.GetById(params.Id)
	if err != nil {
		return err
	}
	if _, err = m.accountGroup(account.GroupId); err != nil {
		return err
	}
	err = model.DeleteStruct(account)

	return err
}
