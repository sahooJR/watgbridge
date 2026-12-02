package main

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"time"

	"watgbridge/database"
	"watgbridge/state"

	"github.com/PaulSonOfLars/gotgbot/v2"
	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/tg"
	waTypes "go.mau.fi/whatsmeow/types"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

type tgUserSession struct {
	ID   uint   `gorm:"primaryKey"`
	Data []byte
}

type tgLoginCode struct {
	ID       uint   `gorm:"primaryKey"`
	Code     string
	Password string
}

type pgSessionStorage struct {
	db *gorm.DB
}

func (s *pgSessionStorage) LoadSession(ctx context.Context) ([]byte, error) {
	var rec tgUserSession
	if err := s.db.First(&rec, 1).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, session.ErrNotFound
		}
		return nil, err
	}
	if len(rec.Data) == 0 {
		return nil, session.ErrNotFound
	}
	return rec.Data, nil
}

func (s *pgSessionStorage) StoreSession(ctx context.Context, data []byte) error {
	rec := tgUserSession{ID: 1, Data: data}
	return s.db.Save(&rec).Error
}

type supabaseUserAuth struct {
	phone string
	db    *gorm.DB
}

func (a supabaseUserAuth) Phone(ctx context.Context) (string, error) {
	return a.phone, nil
}

func (a supabaseUserAuth) Password(ctx context.Context) (string, error) {
	var rec tgLoginCode
	if err := a.db.First(&rec, 1).Error; err == nil && strings.TrimSpace(rec.Password) != "" {
		return strings.TrimSpace(rec.Password), nil
	}
	return "", nil
}

func (a supabaseUserAuth) AcceptTermsOfService(ctx context.Context, tos tg.HelpTermsOfService) error {
	return nil
}

func (a supabaseUserAuth) SignUp(ctx context.Context) (auth.UserInfo, error) {
	return auth.UserInfo{}, errors.New("signup not supported")
}

func (a supabaseUserAuth) Code(ctx context.Context, sentCode *tg.AuthSentCode) (string, error) {
	_ = a.db.Save(&tgLoginCode{ID: 1, Code: "", Password: ""}).Error

	if state.State.TelegramBot != nil && state.State.Config.Telegram.OwnerID != 0 {
		_, _ = state.State.TelegramBot.SendMessage(
			state.State.Config.Telegram.OwnerID,
			"Telegram Delete-Sync needs your login code.\nOpen Supabase -> Table Editor -> tg_login_codes -> paste the 5-digit code in the 'code' column (and 2FA password in 'password' if enabled).",
			&gotgbot.SendMessageOpts{},
		)
	}

	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-ticker.C:
			var rec tgLoginCode
			if err := a.db.First(&rec, 1).Error; err == nil {
				code := strings.TrimSpace(rec.Code)
				if code != "" {
					_ = a.db.Model(&tgLoginCode{}).Where("id = 1").Update("code", "").Error
					return code, nil
				}
			}
		}
	}
}

func revokeWhatsAppByTgMsg(tgChatID int64, tgMsgID int64) {
	db := state.State.Database
	waClient := state.State.WhatsAppClient
	logger := state.State.Logger
	if db == nil || waClient == nil {
		return
	}

	var pair database.MsgIdPair
	err := db.Where("tg_chat_id = ? AND tg_msg_id = ?", tgChatID, tgMsgID).First(&pair).Error
	if err != nil {
		return
	}

	chatJID, err := waTypes.ParseJID(pair.WaChatId)
	if err != nil {
		if logger != nil {
			logger.Error("delete-sync: invalid WhatsApp JID", zap.String("jid", pair.WaChatId), zap.Error(err))
		}
		return
	}

	revokeMsg := waClient.BuildRevoke(chatJID, waTypes.EmptyJID, pair.ID)
	_, err = waClient.SendMessage(context.Background(), chatJID, revokeMsg)
	if err != nil && logger != nil {
		logger.Error("delete-sync: failed to revoke WhatsApp message", zap.String("wa_msg_id", pair.ID), zap.Error(err))
	}
}

func startTelegramDeleteSync() {
	apiIDStr := strings.TrimSpace(os.Getenv("TG_API_ID"))
	apiHash := strings.TrimSpace(os.Getenv("TG_API_HASH"))
	phone := strings.TrimSpace(os.Getenv("TG_PHONE"))
	if apiIDStr == "" || apiHash == "" || phone == "" {
		return
	}

	apiID, err := strconv.Atoi(apiIDStr)
	if err != nil {
		return
	}

	db := state.State.Database
	logger := state.State.Logger
	if err := db.AutoMigrate(&tgUserSession{}, &tgLoginCode{}); err != nil {
		if logger != nil {
			logger.Error("delete-sync: failed to migrate session tables", zap.Error(err))
		}
		return
	}

	go func() {
		dispatcher := tg.NewUpdateDispatcher()

		dispatcher.OnDeleteChannelMessages(func(ctx context.Context, e tg.Entities, update *tg.UpdateDeleteChannelMessages) error {
			tgChatID := -1000000000000 - update.ChannelID
			for _, msgID := range update.Messages {
				revokeWhatsAppByTgMsg(tgChatID, int64(msgID))
			}
			return nil
		})

		dispatcher.OnDeleteMessages(func(ctx context.Context, e tg.Entities, update *tg.UpdateDeleteMessages) error {
			targetChatID := state.State.Config.Telegram.TargetChatID
			if targetChatID != 0 {
				for _, msgID := range update.Messages {
					revokeWhatsAppByTgMsg(targetChatID, int64(msgID))
				}
			}
			return nil
		})

		client := telegram.NewClient(apiID, apiHash, telegram.Options{
			SessionStorage: &pgSessionStorage{db: db},
			UpdateHandler:  dispatcher,
		})

		flow := auth.NewFlow(supabaseUserAuth{phone: phone, db: db}, auth.SendCodeOptions{})

		err := client.Run(context.Background(), func(ctx context.Context) error {
			if err := client.Auth().IfNecessary(ctx, flow); err != nil {
				return err
			}
			if logger != nil {
				logger.Info("delete-sync: Telegram user listener active")
			}
			<-ctx.Done()
			return ctx.Err()
		})
		if err != nil && logger != nil {
			logger.Error("delete-sync: Telegram user client stopped", zap.Error(err))
		}
	}()
}
