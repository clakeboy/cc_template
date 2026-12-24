package models

import (
	"cc_template/common"
	"slices"
	"strings"

	"github.com/clakeboy/storm-rev/v2"
)

// 初始化时创建的系统管理员组。
const AdminGroupID = 1

// 后台用户组
type GroupData struct {
	Id           int      `storm:"id,increment" json:"id"` //主键,自增长
	Name         string   `storm:"index" json:"name"`      //组名称
	MenuList     []int    `json:"menu_list"`               //分组菜单项
	Actions      []string `json:"actions"`                 // 控制器及方法
	Features     []string `json:"features"`                // 页面功能
	CreatedDate  int64    `json:"created_date"`            //创建时间
	CreatedBy    string   `json:"created_by"`              //创建人
	ModifiedDate int64    `json:"modified_date"`           //修改时间
	ModifiedBy   string   `json:"modified_by"`             //修改人
}

// 判断是否具有指定方法或整个控制器的权限。
func (g *GroupData) Allows(key string) bool {
	name, _, _ := strings.Cut(key, "/")
	return g.Id == AdminGroupID || slices.Contains(g.Actions, key) || slices.Contains(g.Actions, name+"/*")
}

// 表名
type GroupModel struct {
	Table string `json:"table"` //表名
	CommonModel[GroupData]
}

func NewGroupModel(db *storm.DB) *GroupModel {
	if db == nil {
		db = common.BDB
	}

	return &GroupModel{
		Table: "group",
		CommonModel: CommonModel[GroupData]{
			Order: "DESC",
			Node:  db.From("group"),
		},
	}
}

// 通过NAME拿到记录
func (g *GroupModel) GetByName(name string) (*GroupData, error) {
	data := new(GroupData)
	err := g.One("Name", name, data)
	if err != nil {
		return nil, err
	}
	return data, nil
}
