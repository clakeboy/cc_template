package components

import (
	"cc_template/models"
	"strconv"

	"github.com/clakeboy/golib/httputils"
	"github.com/gin-gonic/gin"
)

var CookieName = "gb_acc"

func AuthAccount(c *gin.Context) (*models.AccountData, error) {
	if cached, ok := c.Get("currentAccount"); ok {
		return cached.(*models.AccountData), nil
	}
	cookie := c.MustGet("cookie").(*httputils.HttpCookie)
	acc, err := cookie.Get(CookieName)

	if err != nil {
		return nil, err
	}

	id, err := strconv.Atoi(acc)
	if err != nil {
		return nil, err
	}

	model := models.NewAccountModel(nil)
	account, err := model.GetById(id)
	if err == nil {
		c.Set("currentAccount", account)
	}
	return account, err
}
